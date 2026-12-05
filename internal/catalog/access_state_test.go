package catalog

import (
	"testing"
	"time"
)

// CAT-15 (FTR.NAB.CMN-0001 R11): the listing distinguishes every access state,
// including the exact instant at which the access expires.
func TestConnectionAccessState(t *testing.T) {
	now := time.Date(2026, time.December, 4, 12, 0, 0, 0, time.UTC)
	future := now.Add(time.Second)
	past := now.Add(-time.Second)
	for _, tc := range []struct {
		name           string
		connected      bool
		personal       bool
		expiresAt      *time.Time
		needsReconnect bool
		want           AccessState
	}{
		{name: "disconnected", want: "none"},
		{name: "platform", connected: true, expiresAt: &future, want: "none"},
		{name: "valid", connected: true, personal: true, expiresAt: &future, want: "valid"},
		{name: "no expiry", connected: true, personal: true, want: "no_expiry"},
		{name: "expired", connected: true, personal: true, expiresAt: &past, want: "expired"},
		{name: "expires now", connected: true, personal: true, expiresAt: &now, want: "expired"},
		{name: "reconnect before expiry", connected: true, personal: true, expiresAt: &future, needsReconnect: true, want: "reconnect"},
		{name: "reconnect after expiry", connected: true, personal: true, expiresAt: &past, needsReconnect: true, want: "reconnect"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := connectionAccessState(tc.connected, tc.personal, tc.expiresAt, tc.needsReconnect, now); got != tc.want {
				t.Fatalf("access state %q, want %q", got, tc.want)
			}
		})
	}
}
