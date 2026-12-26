package hub

import (
	"testing"
	"time"
)

func TestParsePeersFlag(t *testing.T) {
	peers, err := ParsePeersFlag("gpu1=http://100.64.0.2:7681?token=tok1, https://dev2.example.com:8443?token=tok2")
	if err != nil {
		t.Fatalf("ParsePeersFlag error: %v", err)
	}
	if len(peers) != 2 {
		t.Fatalf("got %d peers, want 2", len(peers))
	}
	if peers[0].Name != "gpu1" || peers[0].BaseURL != "http://100.64.0.2:7681" || peers[0].Token != "tok1" {
		t.Fatalf("unexpected peer[0]: %+v", peers[0])
	}
	if peers[1].Name != "dev2.example.com" || peers[1].BaseURL != "https://dev2.example.com:8443" || peers[1].Token != "tok2" {
		t.Fatalf("unexpected peer[1]: %+v", peers[1])
	}
}

func TestSplitNodePaneID(t *testing.T) {
	peer, raw, ok := SplitNodePaneID("@gpu1:%3")
	if !ok || peer != "gpu1" || raw != "%3" {
		t.Fatalf("got (%q, %q, %v)", peer, raw, ok)
	}
	peer2, raw2, ok2 := SplitNodePaneID("@gpu1:work:%0")
	if !ok2 || peer2 != "gpu1" || raw2 != "work:%0" {
		t.Fatalf("got (%q, %q, %v)", peer2, raw2, ok2)
	}
	_, raw3, ok3 := SplitNodePaneID("%3")
	if ok3 || raw3 != "%3" {
		t.Fatalf("local pane should not be remote: (%q, %v)", raw3, ok3)
	}
}

func TestBeaconSignAndVerify(t *testing.T) {
	now := time.Now()
	b := udpBeacon{
		Service: "rtd",
		Scheme:  "https",
		Name:    "gpu1",
		Port:    7681,
		TS:      now.Unix(),
		Sig:     signBeacon("shared-secret", "https", "gpu1", 7681, now.Unix()),
	}
	if !verifyBeacon("shared-secret", b, now) {
		t.Fatalf("expected valid beacon")
	}
	if verifyBeacon("wrong-secret", b, now) {
		t.Fatalf("expected wrong secret to fail")
	}
	bOld := b
	bOld.TS = now.Unix() - 120
	bOld.Sig = signBeacon("shared-secret", "https", "gpu1", 7681, bOld.TS)
	if verifyBeacon("shared-secret", bOld, now) {
		t.Fatalf("expected expired beacon to fail")
	}
}

func TestResolveRemotePeerURL(t *testing.T) {
	u, err := ResolveRemotePeerURL(RegisterRequest{Name: "gpu1", Port: 7681}, "100.74.23.10:51234")
	if err != nil || u != "http://100.74.23.10:7681" {
		t.Fatalf("got (%q, %v)", u, err)
	}
	u2, err := ResolveRemotePeerURL(RegisterRequest{Name: "gpu1", BaseURL: "https://gpu1.ts.net/"}, "10.0.0.1:1234")
	if err != nil || u2 != "https://gpu1.ts.net" {
		t.Fatalf("got (%q, %v)", u2, err)
	}
}
