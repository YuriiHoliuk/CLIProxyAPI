package test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	executor "github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers/claude"
	auth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

// A quota rejection and two organization refusals must not end a request while
// a healthy fourth account is left, with max-retry-credentials at 3.
func TestClaudeOrganizationRefusalReachesHealthyAccount(t *testing.T) {
	const model = "claude-opus-5-5"
	for _, mode := range []string{"execute", "stream"} {
		t.Run(mode, func(t *testing.T) {
			var attempts atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "application/json")
				switch attempts.Add(1) {
				case 1:
					w.WriteHeader(http.StatusTooManyRequests)
					_, _ = io.WriteString(w, `{"type":"error","error":{"type":"rate_limit_error","message":"This request would exceed your account's rate limit. Please try again later."}}`)
				case 2, 3:
					w.WriteHeader(http.StatusForbidden)
					_, _ = io.WriteString(w, `{"type":"error","error":{"type":"permission_error","message":"OAuth authentication is currently not allowed for this organization.","details":{"error_code":"oauth_not_allowed_for_organization"}}}`)
				default:
					if mode == "execute" {
						_, _ = io.WriteString(w, `{"id":"msg_1","type":"message","role":"assistant","model":"`+model+`","content":[{"type":"text","text":"healthy"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)
						return
					}
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = io.WriteString(w, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\""+model+"\",\"content\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n"+
						"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n"+
						"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"healthy\"}}\n\n"+
						"event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n"+
						"event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\n"+
						"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
				}
			}))
			defer upstream.Close()

			cfg := &config.Config{Claude: config.ClaudeConfig{ProxyOnly: true}}
			manager := auth.NewManager(nil, &auth.RoundRobinSelector{}, nil)
			manager.SetConfig(cfg)
			manager.SetRetryConfig(0, 0, 3)
			manager.RegisterExecutor(executor.NewClaudeExecutor(cfg))
			for _, suffix := range []string{"a", "b", "c", "d"} {
				id := "organization-refusal-" + mode + "-" + suffix
				account := &auth.Auth{ID: id, Provider: "claude", Status: auth.StatusActive, Attributes: map[string]string{"api_key": "sk-ant-oat01-" + id, "base_url": upstream.URL}, Metadata: map[string]any{"is_setup_token": true, "machine_device_id": strings.Repeat("d", 64)}}
				registry.GetGlobalRegistry().RegisterClient(id, "claude", []*registry.ModelInfo{{ID: model}})
				t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
				if _, errRegister := manager.Register(context.Background(), account); errRegister != nil {
					t.Fatal(errRegister)
				}
			}

			gin.SetMode(gin.TestMode)
			router := gin.New()
			router.POST("/v1/messages", claude.NewClaudeCodeAPIHandler(handlers.NewBaseAPIHandlers(&cfg.SDKConfig, manager)).ClaudeMessages)
			payload := `{"model":"` + model + `","messages":[{"role":"user","content":"ok"}]}`
			if mode == "stream" {
				payload = `{"model":"` + model + `","stream":true,"messages":[{"role":"user","content":"ok"}]}`
			}
			proxy := httptest.NewServer(router)
			defer proxy.Close()
			request, errRequest := http.NewRequest(http.MethodPost, proxy.URL+"/v1/messages", strings.NewReader(payload))
			if errRequest != nil {
				t.Fatal(errRequest)
			}
			request.Header.Set("User-Agent", "claude-cli/2.1.296 (external, cli)")
			response, errDo := http.DefaultClient.Do(request)
			if errDo != nil {
				t.Fatal(errDo)
			}
			body, _ := io.ReadAll(response.Body)
			_ = response.Body.Close()
			if response.StatusCode != http.StatusOK || !strings.Contains(string(body), "healthy") {
				t.Fatalf("status=%d body=%s, want the healthy account's answer", response.StatusCode, body)
			}
			if got := attempts.Load(); got != 4 {
				t.Fatalf("upstream attempts = %d, want 4", got)
			}
		})
	}
}
