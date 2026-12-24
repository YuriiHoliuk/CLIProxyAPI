package executor

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	coreusage "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

type usageRecorder struct {
	auth    string
	records chan coreusage.Record
}

func (r *usageRecorder) HandleUsage(_ context.Context, record coreusage.Record) {
	if record.AuthID == r.auth {
		r.records <- record
	}
}

// A caller that leaves mid-stream still spent the input tokens.
func TestClaudeProxyOnlyAbortedStreamPublishesUsage(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_aborted\",\"usage\":{\"input_tokens\":2,\"cache_read_input_tokens\":900,\"cache_creation_input_tokens\":80,\"cache_creation\":{\"ephemeral_1h_input_tokens\":80},\"output_tokens\":1}}}\n\n")
		for r.Context().Err() == nil {
			if _, err := fmt.Fprint(w, "event: ping\ndata: {\"type\":\"ping\"}\n\n"); err != nil {
				return
			}
			w.(http.Flusher).Flush()
		}
	}))
	defer server.Close()

	recorder := &usageRecorder{auth: "aborted-stream", records: make(chan coreusage.Record, 4)}
	coreusage.RegisterNamedPlugin("proxy-only-abort-test", recorder)
	e := NewClaudeExecutor(&config.Config{Claude: config.ClaudeConfig{ProxyOnly: true}})
	a := &cliproxyauth.Auth{ID: recorder.auth, Provider: "claude", Attributes: map[string]string{"api_key": "sk-ant-oat01-selected", "base_url": server.URL}, Metadata: map[string]any{"is_setup_token": true, "machine_device_id": strings.Repeat("d", 64)}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	headers := http.Header{"User-Agent": []string{"claude-cli/2.1.285 (external, cli)"}}
	stream, err := e.ExecuteStream(ctx, a, cliproxyexecutor.Request{Model: "claude-opus-5-6", Payload: []byte(`{"model":"claude-opus-5-6","stream":true,"messages":[]}`)}, cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatClaude, Headers: headers})
	if err != nil {
		t.Fatal(err)
	}
	// The usage line has passed once a later event arrives; then nobody reads.
	for chunk := range stream.Chunks {
		if strings.Contains(string(chunk.Payload), "ping") {
			break
		}
	}
	cancel()

	select {
	case record := <-recorder.records:
		d := record.Detail
		if !record.Failed || d.ResponseID != "msg_aborted" || d.InputTokens != 2 || d.CacheReadTokens != 900 || d.CacheCreationTokens != 80 || d.CacheCreation1hTokens != 80 {
			t.Fatalf("record: failed=%v detail=%+v", record.Failed, d)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("aborted stream published no usage")
	}
}
