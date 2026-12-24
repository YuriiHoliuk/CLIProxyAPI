package cliproxy

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/usageledger"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
)

// A record published just before the restart is on disk after it.
func TestQueuedUsageReachesTheLedgerBeforeExit(t *testing.T) {
	dir := t.TempDir()
	manager := usage.NewManager(0)
	ledger := usageledger.Open(dir)
	manager.Register(ledger)
	manager.Start(context.Background())
	for range 100 {
		manager.Publish(context.Background(), usage.Record{Provider: "claude", Model: "m"})
	}
	manager.Stop()
	if err := manager.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob(filepath.Join(dir, "*.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, path := range files {
		raw, errRead := os.ReadFile(path)
		if errRead != nil {
			t.Fatal(errRead)
		}
		count += strings.Count(string(raw), `"id":`)
	}
	if count != 100 {
		t.Fatalf("%d of 100 records on disk", count)
	}
}
