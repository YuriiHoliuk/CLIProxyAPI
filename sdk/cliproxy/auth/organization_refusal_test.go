package auth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executionregistry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

const organizationRefusalTestModel = "test-model"

func organizationRefusal() error {
	return &upstreamStatusError{http.StatusForbidden, `{"type":"error","error":{"type":"permission_error","message":"OAuth authentication is currently not allowed for this organization.","details":{"error_code":"oauth_not_allowed_for_organization"}}}`}
}

func upstreamFailure(status int) error {
	return &upstreamStatusError{status, fmt.Sprintf(`{"type":"error","error":{"type":"test_error","message":"status %d"}}`, status)}
}

type upstreamStatusError struct {
	status int
	body   string
}

func (e *upstreamStatusError) Error() string   { return e.body }
func (e *upstreamStatusError) StatusCode() int { return e.status }

// scriptedExecutor fails its n-th call with the n-th scripted error and
// succeeds once the script is over, whichever credential is selected.
type scriptedExecutor struct {
	script []error
	calls  atomic.Int32
}

func (e *scriptedExecutor) next(ctx context.Context) error {
	call := int(e.calls.Add(1))
	cliproxyexecutor.MarkUpstreamAttempt(ctx)
	if call <= len(e.script) {
		return e.script[call-1]
	}
	return nil
}

func (*scriptedExecutor) Identifier() string { return "claude" }

func (e *scriptedExecutor) Execute(ctx context.Context, _ *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	return cliproxyexecutor.Response{Payload: []byte("ok")}, e.next(ctx)
}

func (e *scriptedExecutor) CountTokens(ctx context.Context, _ *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	return cliproxyexecutor.Response{Payload: []byte("ok")}, e.next(ctx)
}

func (e *scriptedExecutor) ExecuteStream(ctx context.Context, _ *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	if err := e.next(ctx); err != nil {
		return nil, err
	}
	chunks := make(chan cliproxyexecutor.StreamChunk, 1)
	chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("ok")}
	close(chunks)
	return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
}

func (*scriptedExecutor) Refresh(_ context.Context, auth *Auth) (*Auth, error) { return auth, nil }

func (*scriptedExecutor) HttpRequest(context.Context, *Auth, *http.Request) (*http.Response, error) {
	return nil, errors.New("not implemented")
}

func newOrganizationRefusalManager(t *testing.T, home bool, accounts, limit int, script []error) (*Manager, *scriptedExecutor) {
	t.Helper()
	manager := NewManager(nil, nil, nil)
	executor := &scriptedExecutor{script: script}
	pool := make([]Auth, accounts)
	for i := range pool {
		pool[i] = Auth{ID: fmt.Sprintf("%s-account-%d", t.Name(), i+1), Provider: "claude", Status: StatusActive}
	}
	if home {
		manager.SetConfig(&internalconfig.Config{Home: internalconfig.HomeConfig{Enabled: true}})
		manager.PublishHomeDispatch(&accountedHomeExecutionDispatcher{auths: pool}, executionregistry.New(), 1)
	}
	manager.SetRetryConfig(0, 0, limit)
	manager.RegisterExecutor(executor)
	if home {
		return manager, executor
	}
	for i := range pool {
		id := pool[i].ID
		registry.GetGlobalRegistry().RegisterClient(id, "claude", []*registry.ModelInfo{{ID: organizationRefusalTestModel}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
		if _, errRegister := manager.Register(context.Background(), &pool[i]); errRegister != nil {
			t.Fatalf("register account: %v", errRegister)
		}
	}
	return manager, executor
}

func TestOrganizationRefusalKeepsCredentialLimit(t *testing.T) {
	request := cliproxyexecutor.Request{Model: organizationRefusalTestModel}
	providers := []string{"claude"}
	modes := map[string]func(*Manager) error{
		"execute": func(m *Manager) error {
			_, err := m.Execute(context.Background(), providers, request, cliproxyexecutor.Options{})
			return err
		},
		"count": func(m *Manager) error {
			_, err := m.ExecuteCount(context.Background(), providers, request, cliproxyexecutor.Options{})
			return err
		},
		"stream": func(m *Manager) error {
			result, err := m.ExecuteStream(context.Background(), providers, request, cliproxyexecutor.Options{Stream: true})
			if err != nil {
				return err
			}
			for chunk := range result.Chunks {
				if chunk.Err != nil {
					return chunk.Err
				}
			}
			return nil
		},
	}
	limited, refused := upstreamFailure(http.StatusTooManyRequests), organizationRefusal()
	forbidden, broken := upstreamFailure(http.StatusForbidden), upstreamFailure(http.StatusInternalServerError)

	tests := []struct {
		name        string
		accounts    int
		limit       int
		script      []error
		wantCalls   int32
		wantStatus  int // 0 means success
		wantRefusal bool
	}{
		{name: "limited then two refusals reach the healthy account", accounts: 4, limit: 3, script: []error{limited, refused, refused}, wantCalls: 4},
		{name: "refusals alone exceed the limit", accounts: 5, limit: 1, script: []error{refused, refused, refused, refused}, wantCalls: 5},
		{name: "all refused", accounts: 5, limit: 3, script: []error{refused, refused, refused, refused, refused}, wantCalls: 5, wantStatus: http.StatusForbidden, wantRefusal: true},
		{name: "exhausted then refused reports the quota", accounts: 3, limit: 3, script: []error{limited, refused, refused}, wantCalls: 3, wantStatus: http.StatusTooManyRequests},
		{name: "refused then exhausted reports the quota", accounts: 3, limit: 3, script: []error{refused, refused, limited}, wantCalls: 3, wantStatus: http.StatusTooManyRequests},
		{name: "other failures still count between refusals", accounts: 6, limit: 2, script: []error{refused, limited, refused, broken}, wantCalls: 4, wantStatus: http.StatusInternalServerError},
		{name: "other forbidden answers still count", accounts: 4, limit: 3, script: []error{forbidden, forbidden, forbidden}, wantCalls: 3, wantStatus: http.StatusForbidden},
		{name: "exhausted accounts still count", accounts: 4, limit: 3, script: []error{limited, limited, limited}, wantCalls: 3, wantStatus: http.StatusTooManyRequests},
	}
	for _, tc := range tests {
		for mode, invoke := range modes {
			for _, home := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/home=%t", tc.name, mode, home), func(t *testing.T) {
					manager, executor := newOrganizationRefusalManager(t, home, tc.accounts, tc.limit, tc.script)
					err := invoke(manager)
					if calls := executor.calls.Load(); calls != tc.wantCalls {
						t.Errorf("upstream calls = %d, want %d", calls, tc.wantCalls)
					}
					if status := statusCodeFromError(err); status != tc.wantStatus || (err == nil) != (tc.wantStatus == 0) {
						t.Errorf("error = %v (status %d), want status %d", err, status, tc.wantStatus)
					}
					if got := isOrganizationRefusalError(err); got != tc.wantRefusal {
						t.Errorf("organization refusal = %t, want %t: %v", got, tc.wantRefusal, err)
					}
				})
			}
		}
	}
}

func TestIsOrganizationRefusalError(t *testing.T) {
	refusal := organizationRefusal()
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"refusal", refusal, true},
		{"wrapped upstream attempt", markUpstreamExecutionAttempt(refusal), true},
		{"stream bootstrap", newStreamBootstrapError(refusal, nil), true},
		{"message without details", &Error{HTTPStatus: http.StatusForbidden, Message: "OAuth authentication is currently not allowed for this organization."}, true},
		{"other forbidden", upstreamFailure(http.StatusForbidden), false},
		{"same body with another status", &Error{HTTPStatus: http.StatusBadRequest, Message: refusal.Error()}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isOrganizationRefusalError(tc.err); got != tc.want {
				t.Fatalf("isOrganizationRefusalError() = %t, want %t", got, tc.want)
			}
		})
	}
}
