package hub

import "testing"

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
