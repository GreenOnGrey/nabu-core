package catalog

import (
	"testing"
	"time"
)

// FTR.NAB.CMN-0001 R11: a provider that did not answer is not a refusal of the
// grant — the connection keeps its state and the call is repeated. Only a 4xx of
// the endpoint, save 408 and 429, names the grant.
func TestTokenFailureClass(t *testing.T) {
	cases := []struct {
		name      string
		status    int
		transient bool
	}{
		{"no answer", 0, true},
		{"provider failed", 500, true},
		{"provider is overloaded", 503, true},
		{"too many requests", 429, true},
		{"request timeout", 408, true},
		{"answer without an access", 200, true},
		{"redirect", 302, true},
		{"refused grant", 400, false},
		{"revoked grant", 401, false},
		{"refused client", 403, false},
	}
	for _, c := range cases {
		if got := transientStatus(c.status); got != c.transient {
			t.Errorf("%s: transient %v, want %v", c.name, got, c.transient)
		}
	}
}

// FTR.NAB.CMN-0001 R11: the access is renewed before it ends, and an access that
// was just stored is used inside the skew — a provider of short-lived tokens is
// not asked before every call.
func TestNeedsRefresh(t *testing.T) {
	at := func(d time.Duration) *time.Time { v := time.Now().Add(d); return &v }
	old, just := time.Now().Add(-time.Hour), time.Now().Add(-time.Second)
	ref := connection{ref: []byte("refresh")}
	with := func(exp *time.Time, stored time.Time) connection {
		c := ref
		c.exp, c.stored = exp, stored
		return c
	}

	if needsRefresh("token", with(at(time.Minute), old)) {
		t.Error("a personal token is never refreshed")
	}
	if needsRefresh("oauth", with(nil, old)) {
		t.Error("an access without an expiry is not refreshed")
	}
	if needsRefresh("oauth", connection{exp: at(time.Minute), stored: old}) {
		t.Error("an access without a refresh token is not refreshed")
	}
	if !needsRefresh("oauth", with(at(-time.Minute), old)) {
		t.Error("an expired access is refreshed")
	}
	if !needsRefresh("oauth", with(at(3*time.Minute), old)) {
		t.Error("an access inside the skew is refreshed")
	}
	if needsRefresh("oauth", with(at(time.Hour), old)) {
		t.Error("a long-lived access is not refreshed")
	}
	if needsRefresh("oauth", with(at(3*time.Minute), just)) {
		t.Error("an access stored a moment ago is not refreshed again")
	}
	if !needsRefresh("oauth", with(at(-time.Minute), just)) {
		t.Error("an expired access is refreshed even when it was stored a moment ago")
	}
}
