package hub

import (
	"testing"
	"time"
)

func TestVerifyBeaconForDiscovery(t *testing.T) {
	now := time.Unix(1700000000, 0)
	makeBeacon := func(token string) udpBeacon {
		return udpBeacon{
			Service: "rtd",
			Scheme:  "http",
			Name:    "peer-a",
			Port:    7681,
			TS:      now.Unix(),
			Sig:     signBeacon(token, "http", "peer-a", 7681, now.Unix()),
		}
	}

	cases := []struct {
		name        string
		curToken    string
		beaconToken string
		want        bool
	}{
		{
			name:        "open local + open peer",
			curToken:    "",
			beaconToken: "",
			want:        true,
		},
		{
			name:        "tokenized local + open peer",
			curToken:    "secret-A",
			beaconToken: "",
			want:        true,
		},
		{
			name:        "matching token",
			curToken:    "secret-A",
			beaconToken: "secret-A",
			want:        true,
		},
		{
			name:        "mismatched non-empty tokens",
			curToken:    "secret-A",
			beaconToken: "secret-B",
			want:        false,
		},
		{
			name:        "open local + tokenized peer",
			curToken:    "",
			beaconToken: "secret-A",
			want:        false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := makeBeacon(tc.beaconToken)
			got := verifyBeaconForDiscovery(tc.curToken, b, now)
			if got != tc.want {
				t.Fatalf("verifyBeaconForDiscovery(%q, beacon(%q)) = %v, want %v", tc.curToken, tc.beaconToken, got, tc.want)
			}
		})
	}
}
