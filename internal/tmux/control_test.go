package tmux

import "testing"

func TestUnescapeOctal(t *testing.T) {
	in := `HELLO\015\012\033[32mOK\033[0m\134`
	got := string(UnescapeOctal(in))
	want := "HELLO\r\n\x1b[32mOK\x1b[0m\\"
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestQuoteTmux(t *testing.T) {
	got := QuoteTmux(`a "b" $c \d`)
	want := `"a \"b\" \$c \\d"`
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestQualifyAndSplitPaneID(t *testing.T) {
	if got := QualifyPaneID("default", "%3"); got != "%3" {
		t.Fatalf("default socket should stay unqualified, got %q", got)
	}
	if got := QualifyPaneID("work", "%0"); got != "work:%0" {
		t.Fatalf("named socket got %q, want work:%%0", got)
	}
	s, p := SplitPaneID("work:%0")
	if s != "work" || p != "%0" {
		t.Fatalf("SplitPaneID got (%q, %q)", s, p)
	}
	s2, p2 := SplitPaneID("%5")
	if s2 != "default" || p2 != "%5" {
		t.Fatalf("SplitPaneID unqualified got (%q, %q)", s2, p2)
	}
}
