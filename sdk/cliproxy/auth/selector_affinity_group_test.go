package auth

import (
	"context"
	"net/http"
	"testing"

	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

// Sessions that name the same affinity group share one binding, whatever their own
// session ids, so a client that rotates sessions keeps its prompt cache on one account.
func TestSessionAffinitySelector_AffinityGroupSharesOneBinding(t *testing.T) {
	t.Parallel()

	selector := NewSessionAffinitySelector(&RoundRobinSelector{})
	auths := []*Auth{{ID: "auth-a"}, {ID: "auth-b"}, {ID: "auth-c"}}

	pick := func(session, group string) string {
		t.Helper()
		headers := http.Header{"X-Claude-Code-Session-Id": []string{session}}
		if group != "" {
			headers.Set(AffinityGroupHeader, group)
		}
		got, err := selector.Pick(context.Background(), "claude", "claude-opus-5-5", cliproxyexecutor.Options{Headers: headers}, auths)
		if err != nil || got == nil {
			t.Fatalf("Pick(%q, %q) = %v, %v", session, group, got, err)
		}
		return got.ID
	}

	first := pick("11111111-1111-4111-8111-111111111111", "huk-assistant")
	for i, session := range []string{
		"22222222-2222-4222-8222-222222222222",
		"33333333-3333-4333-8333-333333333333",
		"44444444-4444-4444-8444-444444444444",
	} {
		if got := pick(session, "huk-assistant"); got != first {
			t.Fatalf("session %d of the group picked %q, want %q", i, got, first)
		}
	}

	// Without the header, new sessions spread as before.
	seen := map[string]bool{}
	for _, session := range []string{
		"55555555-5555-4555-8555-555555555555",
		"66666666-6666-4666-8666-666666666666",
		"77777777-7777-4777-8777-777777777777",
	} {
		seen[pick(session, "")] = true
	}
	if len(seen) < 2 {
		t.Fatalf("sessions without a group all picked one auth: %v", seen)
	}
}

func TestAffinityGroupRejectsUnsafeValues(t *testing.T) {
	t.Parallel()
	for _, value := range []string{"", "   ", "two words", "line\nbreak", string(make([]byte, 200))} {
		headers := http.Header{}
		headers.Set(AffinityGroupHeader, value)
		if got := affinityGroup(headers); got != "" {
			t.Fatalf("affinityGroup(%q) = %q, want empty", value, got)
		}
	}
	headers := http.Header{}
	headers.Set(AffinityGroupHeader, " huk-assistant ")
	if got := affinityGroup(headers); got != "huk-assistant" {
		t.Fatalf("affinityGroup = %q", got)
	}
}
