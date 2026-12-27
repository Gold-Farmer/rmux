package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

const (
	SectionPeers        = "peers"
	SectionRemovedPeers = "removed_peers"
	SectionRules        = "rules"
	SectionNotifyConfig = "notify_config"
	SectionPins         = "pins"
	SectionAlerts       = "alerts"
)

// ErrPersist marks failures persisting cluster state to SQLite so HTTP handlers
// can report them as server errors rather than client validation errors.
var ErrPersist = errors.New("cluster state persistence failed")

// ClusterSnapshot is a versioned, self-contained replica of all cluster-wide Hub state.
// Every node in the cluster persists a copy in its local SQLite database so any node
// can recover a wiped or replaced Hub without losing configuration, pins, rules, or alerts.
type ClusterSnapshot struct {
	Version      uint64          `json:"version"`
	UpdatedAt    time.Time       `json:"updated_at"`
	OriginNode   string          `json:"origin_node,omitempty"`
	Peers        json.RawMessage `json:"peers,omitempty"`
	RemovedPeers json.RawMessage `json:"removed_peers,omitempty"`
	Rules        json.RawMessage `json:"rules,omitempty"`
	NotifyConfig json.RawMessage `json:"notify_config,omitempty"`
	Pins         json.RawMessage `json:"pins,omitempty"`
	Alerts       json.RawMessage `json:"alerts,omitempty"`
}

// Store wraps a local SQLite database (pure-Go modernc.org/sqlite, WAL mode) storing
// versioned cluster state snapshots.
type Store struct {
	mu   sync.Mutex
	path string
	db   *sql.DB
}

// Open opens (or creates) a SQLite database at path (or ":memory:" for in-memory tests).
func Open(path string) (*Store, error) {
	if path == "" {
		path = ":memory:"
	}
	if path != ":memory:" {
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			return nil, fmt.Errorf("create db dir: %w", err)
		}
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %s: %w", path, err)
	}
	// Single writer connection prevents SQLITE_BUSY under concurrent goroutines.
	db.SetMaxOpenConns(1)

	pragmas := []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA synchronous=NORMAL;",
		"PRAGMA busy_timeout=5000;",
	}
	for _, p := range pragmas {
		if _, err := db.Exec(p); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("exec %s: %w", p, err)
		}
	}

	schema := `
CREATE TABLE IF NOT EXISTS cluster_meta (
	id INTEGER PRIMARY KEY CHECK (id = 1),
	version INTEGER NOT NULL DEFAULT 0,
	updated_at TEXT NOT NULL DEFAULT '',
	origin_node TEXT NOT NULL DEFAULT ''
);
INSERT OR IGNORE INTO cluster_meta (id, version, updated_at, origin_node) VALUES (1, 0, '', '');

CREATE TABLE IF NOT EXISTS cluster_sections (
	section TEXT PRIMARY KEY,
	payload TEXT NOT NULL,
	updated_at TEXT NOT NULL
);
`
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init sqlite schema: %w", err)
	}

	return &Store{path: path, db: db}, nil
}

func (s *Store) Path() string {
	return s.path
}

func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

// LoadSnapshot returns the complete versioned cluster snapshot currently stored locally.
func (s *Store) LoadSnapshot() (ClusterSnapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.loadSnapshotLocked(s.db)
}

type queryable interface {
	QueryRow(query string, args ...any) *sql.Row
	Query(query string, args ...any) (*sql.Rows, error)
}

func (s *Store) loadSnapshotLocked(q queryable) (ClusterSnapshot, error) {
	var snap ClusterSnapshot
	var updatedStr string
	if err := q.QueryRow(`SELECT version, updated_at, origin_node FROM cluster_meta WHERE id = 1`).
		Scan(&snap.Version, &updatedStr, &snap.OriginNode); err != nil {
		return ClusterSnapshot{}, err
	}
	if updatedStr != "" {
		if t, err := time.Parse(time.RFC3339Nano, updatedStr); err == nil {
			snap.UpdatedAt = t
		}
	}

	rows, err := q.Query(`SELECT section, payload FROM cluster_sections`)
	if err != nil {
		return ClusterSnapshot{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var sec, payload string
		if err := rows.Scan(&sec, &payload); err != nil {
			return ClusterSnapshot{}, err
		}
		raw := json.RawMessage(payload)
		switch sec {
		case SectionPeers:
			snap.Peers = raw
		case SectionRemovedPeers:
			snap.RemovedPeers = raw
		case SectionRules:
			snap.Rules = raw
		case SectionNotifyConfig:
			snap.NotifyConfig = raw
		case SectionPins:
			snap.Pins = raw
		case SectionAlerts:
			snap.Alerts = raw
		}
	}
	if err := rows.Err(); err != nil {
		return ClusterSnapshot{}, err
	}
	return snap, nil
}

// SaveSection atomically persists one state section, increments cluster version,
// and returns the full resulting ClusterSnapshot for replication to peers.
func (s *Store) SaveSection(section string, value any, originNode string) (ClusterSnapshot, error) {
	return s.SaveSections(map[string]any{section: value}, originNode)
}

// SaveSections atomically persists one or more state sections, increments cluster version once,
// and returns the full resulting ClusterSnapshot for replication to peers.
func (s *Store) SaveSections(sections map[string]any, originNode string) (ClusterSnapshot, error) {
	return s.SaveSectionsWithDefaults(sections, nil, originNode)
}

// SaveSectionsWithDefaults atomically seeds any missing default sections (INSERT OR IGNORE),
// persists updates (INSERT ... ON CONFLICT DO UPDATE), increments cluster version once,
// and returns the full resulting ClusterSnapshot for replication to peers.
func (s *Store) SaveSectionsWithDefaults(updates, defaults map[string]any, originNode string) (ClusterSnapshot, error) {
	encodedDefaults := make(map[string]string, len(defaults))
	for section, value := range defaults {
		if _, overridden := updates[section]; overridden {
			continue
		}
		data, err := json.Marshal(value)
		if err != nil {
			return ClusterSnapshot{}, fmt.Errorf("marshal default section %s: %w", section, err)
		}
		encodedDefaults[section] = string(data)
	}
	encodedUpdates := make(map[string]string, len(updates))
	for section, value := range updates {
		data, err := json.Marshal(value)
		if err != nil {
			return ClusterSnapshot{}, fmt.Errorf("marshal section %s: %w", section, err)
		}
		encodedUpdates[section] = string(data)
	}
	now := time.Now().UTC()
	nowStr := now.Format(time.RFC3339Nano)

	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := s.db.Begin()
	if err != nil {
		return ClusterSnapshot{}, err
	}
	defer func() { _ = tx.Rollback() }()

	for section, payload := range encodedDefaults {
		if _, err := tx.Exec(
			`INSERT OR IGNORE INTO cluster_sections (section, payload, updated_at) VALUES (?, ?, ?)`,
			section, payload, nowStr,
		); err != nil {
			return ClusterSnapshot{}, err
		}
	}
	for section, payload := range encodedUpdates {
		if _, err := tx.Exec(
			`INSERT INTO cluster_sections (section, payload, updated_at) VALUES (?, ?, ?)
			 ON CONFLICT(section) DO UPDATE SET payload = excluded.payload, updated_at = excluded.updated_at`,
			section, payload, nowStr,
		); err != nil {
			return ClusterSnapshot{}, err
		}
	}
	if _, err := tx.Exec(
		`UPDATE cluster_meta SET version = version + 1, updated_at = ?, origin_node = ? WHERE id = 1`,
		nowStr, originNode,
	); err != nil {
		return ClusterSnapshot{}, err
	}

	snap, err := s.loadSnapshotLocked(tx)
	if err != nil {
		return ClusterSnapshot{}, err
	}
	if err := tx.Commit(); err != nil {
		return ClusterSnapshot{}, err
	}
	return snap, nil
}

// ApplyRemoteSnapshot atomically replaces local state if incoming has a newer version
// (or same non-zero version with a strictly newer UpdatedAt timestamp).
// Returns (true, newSnapshot, nil) when applied, or (false, localSnapshot, nil) when ignored.
func (s *Store) ApplyRemoteSnapshot(incoming ClusterSnapshot) (bool, ClusterSnapshot, error) {
	if incoming.Version == 0 {
		cur, err := s.LoadSnapshot()
		return false, cur, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := s.db.Begin()
	if err != nil {
		return false, ClusterSnapshot{}, err
	}
	defer func() { _ = tx.Rollback() }()

	cur, err := s.loadSnapshotLocked(tx)
	if err != nil {
		return false, ClusterSnapshot{}, err
	}

	newer := incoming.Version > cur.Version ||
		(incoming.Version == cur.Version && incoming.UpdatedAt.After(cur.UpdatedAt))
	if !newer {
		return false, cur, nil
	}

	updatedAt := incoming.UpdatedAt.UTC()
	if updatedAt.IsZero() {
		updatedAt = time.Now().UTC()
	}
	updatedStr := updatedAt.Format(time.RFC3339Nano)

	sections := map[string]json.RawMessage{
		SectionPeers:        incoming.Peers,
		SectionRemovedPeers: incoming.RemovedPeers,
		SectionRules:        incoming.Rules,
		SectionNotifyConfig: incoming.NotifyConfig,
		SectionPins:         incoming.Pins,
		SectionAlerts:       incoming.Alerts,
	}
	for sec, raw := range sections {
		if len(raw) == 0 {
			continue
		}
		if _, err := tx.Exec(
			`INSERT INTO cluster_sections (section, payload, updated_at) VALUES (?, ?, ?)
			 ON CONFLICT(section) DO UPDATE SET payload = excluded.payload, updated_at = excluded.updated_at`,
			sec, string(raw), updatedStr,
		); err != nil {
			return false, ClusterSnapshot{}, err
		}
	}

	if _, err := tx.Exec(
		`UPDATE cluster_meta SET version = ?, updated_at = ?, origin_node = ? WHERE id = 1`,
		incoming.Version, updatedStr, incoming.OriginNode,
	); err != nil {
		return false, ClusterSnapshot{}, err
	}

	next, err := s.loadSnapshotLocked(tx)
	if err != nil {
		return false, ClusterSnapshot{}, err
	}
	if err := tx.Commit(); err != nil {
		return false, ClusterSnapshot{}, err
	}
	return true, next, nil
}
