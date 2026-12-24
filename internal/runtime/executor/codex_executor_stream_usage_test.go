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

// Codex reports tokens only when a response completes, so an aborted one is a failed
// attempt without counts rather than a missing one.
func TestCodexAbortedStreamPublishesFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_aborted\"}}\n\n")
		for r.Context().Err() == nil {
			if _, err := fmt.Fprint(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"x\"}\n\n"); err != nil {
				return
			}
			w.(http.Flusher).Flush()
		}
	}))
	defer server.Close()

	recorder := &usageRecorder{auth: "aborted-codex-stream", records: make(chan coreusage.Record, 4)}
	coreusage.RegisterNamedPlugin("codex-abort-test", recorder)
	e := NewCodexExecutor(&config.Config{})
	a := &cliproxyauth.Auth{ID: recorder.auth, Provider: "codex", Attributes: map[string]string{"api_key": "test", "base_url": server.URL}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := e.ExecuteStream(ctx, a, cliproxyexecutor.Request{Model: "gpt-6-sol", Payload: []byte(`{"model":"gpt-6-sol","input":"hi"}`)}, cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAIResponse, Stream: true})
	if err != nil {
		t.Fatal(err)
	}
	for chunk := range stream.Chunks {
		if strings.Contains(string(chunk.Payload), "output_text.delta") {
			break
		}
	}
	cancel()

	select {
	case record := <-recorder.records:
		if !record.Failed || record.Detail.TotalTokens != 0 {
			t.Fatalf("record: failed=%v detail=%+v", record.Failed, record.Detail)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("aborted stream published no usage")
	}
}
