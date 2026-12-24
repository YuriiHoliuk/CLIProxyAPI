package cliproxy

import (
	"context"
	"path/filepath"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/usageledger"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
	log "github.com/sirupsen/logrus"
)

const (
	usageLedgerPlugin = "usage-ledger"
	// abortedStreamGrace lets streams cut by the server stop publish the usage
	// they already saw.
	abortedStreamGrace = 250 * time.Millisecond
	// usageLedgerStopTimeout bounds how long a stuck disk can delay a restart.
	usageLedgerStopTimeout = 3 * time.Second
)

// startUsageLedger records every request in usage-ledger/ beside the config, or
// under WRITABLE_PATH.
func (s *Service) startUsageLedger() {
	base := util.WritablePath()
	if base == "" {
		if s.configPath == "" {
			return
		}
		base = filepath.Dir(s.configPath)
	}
	ledger := usageledger.Open(filepath.Join(base, usageLedgerPlugin))
	s.usageLedger.Store(ledger)
	usage.RegisterNamedPlugin(usageLedgerPlugin, ledger)
}

// stopUsageLedger runs after the HTTP server closed: it waits for the cut
// streams, delivers the queued records and writes them out.
func (s *Service) stopUsageLedger(ctx context.Context) {
	ledger := s.usageLedger.Load()
	if ledger == nil {
		return
	}
	stopCtx, cancel := context.WithTimeout(ctx, usageLedgerStopTimeout)
	defer cancel()
	select {
	case <-time.After(abortedStreamGrace):
	case <-stopCtx.Done():
	}
	usage.StopDefault()
	if err := usage.DefaultManager().Drain(stopCtx); err != nil {
		log.Warnf("usage ledger: records still queued at shutdown: %v", err)
	}
	if err := ledger.Close(stopCtx); err != nil {
		log.Warn(err)
	}
}
