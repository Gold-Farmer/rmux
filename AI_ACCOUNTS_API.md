# AI accounts API (v1)

Web, native and CLI clients share this interface. Enable collection on each node as described in the [setup guide](README.md#5-ai-account-usage-optional). The Hub owns account identification, deduplication, quota selection and freshness. Clients format dates, translate status codes and render the returned rows.

## Request

`GET /api/ai/accounts` uses existing rmux authentication. Responses are JSON with `Cache-Control: private, no-store`.

| Parameter | Values | Default |
| --- | --- | --- |
| `scope` | `all` includes the local node and configured direct peers. `local` reads only this daemon. | `all` |
| `provider` | One of `codex`, `claude`, `agy`. Omit for all providers. | all providers |

A standalone daemon serves its own accounts. A Hub requests only `scope=local` from peers using their existing credentials. Node names in a Hub response use the aliases from `/api/nodes`. A peer cannot supply extra node names. Counts apply after filtering. Clients consume the result from their chosen Hub. Counts from overlapping Hubs cannot be summed.

## Example response

The example uses fictional IDs and readings. Two machines share one Codex account. A third machine has a different Codex login. Claude Code has no weekly data. Two nodes share an Antigravity login with two independent weekly pools.

```json
{
  "schema_version": 1,
  "generated_at": "2026-12-29T09:00:00Z",
  "partial": true,
  "node_count": 3,
  "account_count": 4,
  "unidentified_count": 0,
  "providers": [
    {
      "provider": "codex",
      "account_count": 2,
      "accounts": [
        {
          "account_id": "c1",
          "identity_source": "provider",
          "label": "Work",
          "plan": "pro",
          "nodes": [
            "desktop",
            "laptop"
          ],
          "subscription_expires_on": "2027-03-01",
          "expiry_source": "manual",
          "weekly_limits": [
            {
              "group_id": "default",
              "group_name": null,
              "remaining_percent": 96,
              "resets_at": "2027-01-04T23:23:01Z",
              "observed_at": "2026-12-29T08:59:03Z",
              "source_node": "desktop",
              "status": "fresh"
            }
          ]
        },
        {
          "account_id": "c2",
          "identity_source": "provider",
          "label": "Personal",
          "plan": "plus",
          "nodes": [
            "server"
          ],
          "subscription_expires_on": null,
          "expiry_source": null,
          "weekly_limits": [
            {
              "group_id": "default",
              "group_name": null,
              "remaining_percent": 0,
              "resets_at": "2026-12-30T10:00:00Z",
              "observed_at": "2026-12-29T08:58:00Z",
              "source_node": "server",
              "status": "fresh"
            }
          ]
        }
      ],
      "unidentified": []
    },
    {
      "provider": "claude",
      "account_count": 1,
      "accounts": [
        {
          "account_id": "a1",
          "identity_source": "provider",
          "label": null,
          "plan": "max",
          "nodes": [
            "laptop"
          ],
          "subscription_expires_on": null,
          "expiry_source": null,
          "weekly_limits": []
        }
      ],
      "unidentified": []
    },
    {
      "provider": "agy",
      "account_count": 1,
      "accounts": [
        {
          "account_id": "g1",
          "identity_source": "provider",
          "label": null,
          "plan": null,
          "nodes": [
            "desktop",
            "server"
          ],
          "subscription_expires_on": null,
          "expiry_source": null,
          "weekly_limits": [
            {
              "group_id": "gemini-weekly",
              "group_name": "Gemini Models",
              "remaining_percent": 81.2,
              "resets_at": null,
              "observed_at": "2026-12-29T08:59:30Z",
              "source_node": "desktop",
              "status": "fresh"
            },
            {
              "group_id": "3p-weekly",
              "group_name": "Claude and GPT models",
              "remaining_percent": 100,
              "resets_at": null,
              "observed_at": "2026-12-29T08:59:30Z",
              "source_node": "desktop",
              "status": "fresh"
            }
          ]
        }
      ],
      "unidentified": []
    }
  ],
  "issues": [
    {
      "node": "laptop",
      "provider": "claude",
      "code": "usage_unavailable"
    }
  ]
}
```

## Identity and counts

- Each node reports at most one login per provider. Conflicting logins on one node produce `ambiguous_login` for that provider. Sessions, windows and panes never affect counts.
- The stable lookup key is the pair `(provider, account_id)`. IDs are opaque, pseudonymous and consistent across nodes using the same identity scheme. Use a stable Codex user identity and a normalized Claude login identity. Never expose email, raw user IDs, CLI output, tokens or filesystem paths. Display labels may change independently.
- Antigravity CLI 1.6.5 exposes the Google login through `agy login --status`. Read it before and after `agy usage --json` under the same profile. Normalize the email by trimming whitespace and lowercasing, then hash it with the provider namespace locally. Use `identity_source=provider`. Preserve each weekly bucket ID as `group_id`. If the login changes during collection, discard that reading and report `ambiguous_login`. If status output is unavailable or unrecognized, keep quota unidentified unless a manual reference is configured. Never scrape an interactive tmux pane.
- For a provider without a stable identity, allow an explicit operator-supplied `account_ref` shared by nodes using that login. Derive an opaque ID in a separate namespace and set `identity_source` to `manual`. A display label, plan, hostname or matching quota alone never establishes a shared identity.
- Unknown identities go into `unidentified` once per node and provider. Their quota can be displayed. Only identified account rows contribute to `account_count`. Missing quota or expiry does not remove an identified account.
- `node_count` counts distinct nodes in scope including unavailable ones. Account node lists contain sorted, unique names with current identity observations. Return providers in codex, claude, agy order and accounts sorted by ID. Omit providers without entries. Arrays are always present, including empty arrays. Clients should tolerate additional fields and unknown provider codes.

## Quota and time semantics

- Only seven-day limits qualify. Each provider-defined model group has an independent stable `group_id`. Use `default` for a single pool. Empty `weekly_limits` means no usable weekly window was reported.
- For each account and group, choose the newest fresh sample across nodes. Break ties by ascending node name. Keep percentage, reset and source together from the same observation. Never add or average percentages. Prefer a valid reading over a newer missing reading.
- `remaining_percent` is a number in [0, 100] or null. Zero means exhausted. A missing reset remains null. Never infer 100% when a reset passes.
- Account requests trigger a background refresh at most once per five minutes per node. A missing percentage with no usable reading has status `unavailable`. A sample older than ten minutes is `stale`. A passed reset is `awaiting_refresh`. With no fresh sample, keep the latest group and timestamps with a null percentage and the corresponding status. Unavailable nodes contribute no cached identity to current counts.
- Timestamps use RFC 3339 UTC. `observed_at` is the original observation time, including for file-backed snapshots. Clients display local time. `subscription_expires_on` is a calendar date (YYYY-MM-DD) without timezone conversion. `expiry_source` is `manual`, `provider` or null. Missing dates remain null. Conflicting expiry dates produce null and `expiry_conflict`. The weekly reset never supplies subscription expiry.

## Partial results and errors

HTTP 200 returns the available snapshot even during warm-up. `partial` is true if any identity is unresolved or any issue is present. Each issue includes a node, nullable provider and stable code. Codes include `collecting`, `disabled`, `invalid_config`, `unsupported_peer`, `node_unreachable`, `ambiguous_login`, `usage_unavailable`, `usage_stale` and `expiry_conflict`. A missing optional expiry alone is normal. A configured, reachable node with no AI logins can return an empty complete snapshot.

HTTP 400 rejects invalid scope or provider. HTTP 401 follows existing authentication handling. HTTP 500 indicates that the service failed to construct a snapshot. Errors carry a JSON `error` string. This read endpoint never initiates login or switches accounts.

## Acceptance checks

1. The example yields four accounts on three nodes from six identified logins.
2. Filtering the example by `provider=codex` returns two accounts, no unidentified profiles and no Claude issue.
3. Identical IDs under two providers remain separate. Two different IDs with the same label remain separate.
4. An expired or offline reading cannot replace a current reading from another node. Zero and null survive JSON round trips.
5. Two AGY nodes reporting the same Google login with different email casing and two model groups yield one account and two weekly limits. A different login with identical limits remains separate.

## Session attribution

`GET /api/sessions` returns the sessions visible to the daemon, including ordinary shell sessions. It uses the same authentication and cache policy as the account endpoint. Each session is identified by `(node, socket_name, session_name)`. The Hub qualifies remote pane IDs just as in `/api/panes`.

| Optional query | Matches |
| --- | --- |
| `scope=local` | Only this daemon. The default `all` includes connected peers. |
| `node=desktop` | Exact node name or Hub alias |
| `provider=codex` | At least one pane running the requested AI provider |
| `account_id=c1` | The opaque ID from the accounts endpoint |

Combine filters with AND. Provider and account must match the same agent. The result keeps the entire session, including other agents and shell panes. For example, `GET /api/sessions?node=desktop&provider=codex&account_id=c1` can return the following mixed session.

```json
{
  "schema_version": 1,
  "generated_at": "2026-12-29T09:00:00Z",
  "session_count": 1,
  "partial": false,
  "issues": [],
  "sessions": [{
    "node": "desktop",
    "socket_name": "default",
    "session_name": "work",
    "pane_ids": ["%1", "%2", "%3"],
    "agents": [
      {"provider":"agy","account_id":"g1","account_label":null,"pane_ids":["%2"]},
      {"provider":"codex","account_id":"c1","account_label":"Work","pane_ids":["%1"]}
    ]
  }]
}
```

The daemon matches the basename of each tmux pane's foreground command to a known CLI. Shell wrappers or renamed binaries can hide that identity. An empty `agents` array means no recognized CLI. Each agent uses the current login for that provider on its node, assuming one login per provider per machine. This does not verify the credentials of an individual process. Join `(provider, account_id)` to the account endpoint for quota data.

If collection is disabled, warming up or missing a login, the agent remains visible with a null `account_id` and `account_label`. An account filter excludes unresolved agents. Check `partial` and `issues` before treating an empty result as definitive. Session-specific issue codes include `missing_identity` and `panes_unavailable`. Quota or expiry alone does not affect identity. Refresh after topology changes and periodically to pick up login changes.
