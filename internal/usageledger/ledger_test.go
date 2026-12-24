package usageledger

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	internallogging "github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	coreusage "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
)

var testNow = time.Date(2026, 11, 6, 12, 0, 0, 0, time.UTC)

func testLedger(t *testing.T) *Ledger {
	t.Helper()
	l := newLedger(filepath.Join(t.TempDir(), "usage-ledger"))
	l.now = func() time.Time { return testNow }
	l.retryDelay = time.Millisecond
	return l
}

func closeLedger(t *testing.T, l *Ledger) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := l.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

// readLines returns every parsable line, which is how a reader treats a torn one.
func readLines(t *testing.T, l *Ledger) (lines []map[string]any, torn int) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(l.dir, "2026-11-06.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	for scanner.Scan() {
		var line map[string]any
		if json.Unmarshal(scanner.Bytes(), &line) != nil {
			torn++
			continue
		}
		lines = append(lines, line)
	}
	return lines, torn
}

func record(id string) coreusage.Record {
	return coreusage.Record{RequestID: id, Provider: "claude", Model: "claude-opus-5-6", RequestedAt: testNow}
}

func TestLedgerWritesOneLinePerRecord(t *testing.T) {
	l := testLedger(t)
	l.start()
	ctx := internallogging.WithClientRequestMetadata(context.Background(), internallogging.ClientRequestMetadata{
		ClientIP: "192.0.2.10", UserAgent: "claude-cli/2.1.0 (external, cli)",
	})
	l.HandleUsage(ctx, coreusage.Record{
		RequestID: "attempt-1", TraceID: "abcd1234", Provider: "claude", AuthID: "account-a.json",
		Model: "claude-opus-5-6", Alias: "claude-opus-5-6", APIKey: "client-key", Source: "person@example.com",
		SessionID: "claude:s1:agent:a1", ParentSessionID: "claude:s1", RequestedAt: testNow, Latency: 1500 * time.Millisecond,
		Failed: true, Fail: coreusage.Failure{StatusCode: 429, Body: "private error text"},
		Detail: coreusage.Detail{
			InputTokens: 10, OutputTokens: 7, ReasoningTokens: 3, CacheReadTokens: 100, CacheCreationTokens: 50, CacheCreation1hTokens: 40, ResponseID: "msg_1",
			TokenBreakdown: coreusage.NewIndependentTokenBreakdown(10, 100, 50, 4, 3, 167),
		},
		ResponseHeaders: http.Header{
			"Anthropic-Ratelimit-Unified-7d-Utilization": []string{"0.42"},
			"Anthropic-Ratelimit-Unified-7d-Reset":       []string{"1794200400"},
			"Set-Cookie":                                 []string{"secret"},
		},
	})
	closeLedger(t, l)

	lines, torn := readLines(t, l)
	if torn != 0 || len(lines) != 2 || lines[0]["event"] != "start" {
		t.Fatalf("lines: %v (torn %d)", lines, torn)
	}
	raw, err := json.Marshal(lines[1])
	if err != nil {
		t.Fatal(err)
	}
	want := `{"auth":"account-a.json","failed":true,"id":"attempt-1","ip":"192.0.2.10","latency_ms":1500,"model":"claude-opus-5-6",` +
		`"parent":"claude:s1","provider":"claude","resp_id":"msg_1","session":"claude:s1:agent:a1","status":429,` +
		`"tokens":{"cache_read":100,"cache_write":50,"cache_write_1h":40,"in":10,"out":7,"reasoning":3,"total":167},` +
		`"trace":"abcd1234","ts":"2026-11-06T12:00:00Z","ua":"claude-cli/2.1.0 (external, cli)",` +
		`"windows":[{"name":"7d","resets_at":"2026-11-09T05:00:00Z","seconds":604800,"used":42}]}`
	if string(raw) != want {
		t.Fatalf("line:\n got %s\nwant %s", raw, want)
	}
}

// flakyFile fails writes while broken, after writing part of the batch.
type flakyFile struct {
	*os.File
	broken func() bool
}

func (f flakyFile) Write(p []byte) (int, error) {
	if f.broken() {
		n, _ := f.File.Write(p[:len(p)/2])
		return n, syscall.ENOSPC
	}
	return f.File.Write(p)
}

func TestLedgerKeepsEveryLineThroughAFullDisk(t *testing.T) {
	l := testLedger(t)
	var mu sync.Mutex
	failures := 0
	recovered := make(chan struct{})
	open := l.openFile
	l.openFile = func(path string) (file, error) {
		f, err := open(path)
		if err != nil {
			return nil, err
		}
		return flakyFile{f.(*os.File), func() bool {
			mu.Lock()
			defer mu.Unlock()
			failures++
			if failures == 4 {
				close(recovered)
			}
			return failures < 4
		}}, nil
	}
	l.start()
	l.HandleUsage(context.Background(), record("during"))
	<-recovered
	l.HandleUsage(context.Background(), record("after"))
	closeLedger(t, l)

	lines, torn := readLines(t, l)
	ids := map[string]bool{}
	for _, line := range lines {
		if id, ok := line["id"].(string); ok {
			ids[id] = true
		}
	}
	if !ids["during"] || !ids["after"] {
		t.Fatalf("lines lost: %v", lines)
	}
	if torn == 0 {
		t.Fatal("the test wrote no torn line")
	}
}

func TestLedgerNeverBlocksWhileTheDiskHangs(t *testing.T) {
	l := testLedger(t)
	l.queue = make(chan []byte, 2)
	hanging := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	open := l.openFile
	l.openFile = func(path string) (file, error) {
		once.Do(func() { close(hanging) })
		<-release
		return open(path)
	}
	l.start()
	<-hanging
	// Two lines fit the queue; the other three are dropped, and no call waits.
	for _, id := range []string{"a", "b", "c", "d", "e"} {
		l.HandleUsage(context.Background(), record(id))
	}
	if got := l.dropped.Load(); got != 3 {
		t.Fatalf("dropped = %d, want 3", got)
	}
	expired, cancel := context.WithCancel(context.Background())
	cancel()
	if err := l.Close(expired); err == nil {
		t.Fatal("Close did not report the stuck writer")
	}
	close(release)
	closeLedger(t, l)

	lines, _ := readLines(t, l)
	var dropped any
	for _, line := range lines {
		if line["event"] == "dropped" {
			dropped = line["count"]
		}
	}
	if dropped != float64(3) {
		t.Fatalf("the ledger does not show its gap: %v", lines)
	}
}

func TestLedgerSurvivesAnUnwritableDirectory(t *testing.T) {
	blocker := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(blocker, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	l := testLedger(t)
	l.dir = filepath.Join(blocker, "usage-ledger")
	l.start()
	l.HandleUsage(context.Background(), record("lost"))
	closeLedger(t, l)
}

func TestLedgerStartsANewLineAfterACrash(t *testing.T) {
	l := testLedger(t)
	if err := os.MkdirAll(l.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(l.dir, "2026-11-06.jsonl"), []byte(`{"id":"cut sho`), 0o600); err != nil {
		t.Fatal(err)
	}
	l.start()
	l.HandleUsage(context.Background(), record("next"))
	closeLedger(t, l)
	lines, torn := readLines(t, l)
	if torn != 1 || len(lines) != 2 || lines[1]["id"] != "next" {
		t.Fatalf("lines: %v (torn %d)", lines, torn)
	}
}

func TestEntryClipsCallerStrings(t *testing.T) {
	r := record("long")
	r.SessionID = strings.Repeat("ї", maxFieldLength)
	if got := newEntry(context.Background(), r, testNow).Session; len(got) > maxFieldLength || !strings.HasPrefix(got, "ї") {
		t.Fatalf("session length %d", len(got))
	}
}
