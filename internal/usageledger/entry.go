package usageledger

import (
	"context"
	"strings"
	"time"

	internallogging "github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	coreusage "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
)

// maxFieldLength bounds caller-controlled strings, so one line stays small.
const maxFieldLength = 256

// entry is one upstream attempt. It holds no prompt, response, error body,
// credential or account label.
type entry struct {
	// ID is unique per attempt; a line written twice carries the same ID.
	ID string `json:"id"`
	// Trace groups the attempts of one inbound request.
	Trace string `json:"trace,omitempty"`
	// ResponseID is the provider's message or response id. Client transcripts
	// store the same id.
	ResponseID string `json:"resp_id,omitempty"`
	// Time is when the attempt started.
	Time      time.Time `json:"ts"`
	LatencyMs int64     `json:"latency_ms"`
	TTFTMs    int64     `json:"ttft_ms,omitempty"`

	Provider      string `json:"provider"`
	Auth          string `json:"auth,omitempty"`
	Model         string `json:"model"`
	Alias         string `json:"alias,omitempty"`
	ResponseModel string `json:"resp_model,omitempty"`
	Effort        string `json:"effort,omitempty"`
	Tier          string `json:"tier,omitempty"`
	ResponseTier  string `json:"resp_tier,omitempty"`

	// Session and Parent keep the raw keys: a subagent's key names its root session.
	Session   string `json:"session,omitempty"`
	Parent    string `json:"parent,omitempty"`
	Endpoint  string `json:"endpoint,omitempty"`
	Stream    bool   `json:"stream,omitempty"`
	ClientIP  string `json:"ip,omitempty"`
	UserAgent string `json:"ua,omitempty"`

	Failed bool `json:"failed,omitempty"`
	Status int  `json:"status,omitempty"`

	Tokens  tokens   `json:"tokens"`
	Windows []window `json:"windows,omitempty"`
}

// tokens are mutually exclusive buckets, except CacheWrite1h (part of
// CacheWrite) and Reasoning (part of Output).
type tokens struct {
	Input        int64 `json:"in"`
	CacheRead    int64 `json:"cache_read"`
	CacheWrite   int64 `json:"cache_write"`
	CacheWrite1h int64 `json:"cache_write_1h,omitempty"`
	Output       int64 `json:"out"`
	Reasoning    int64 `json:"reasoning,omitempty"`
	// Unclassified is a total the provider did not split.
	Unclassified int64 `json:"unclassified,omitempty"`
	Total        int64 `json:"total"`
}

// window is an account limit as this response's own headers reported it.
type window struct {
	Name     string     `json:"name"`
	Seconds  float64    `json:"seconds"`
	Used     float64    `json:"used"`
	ResetsAt *time.Time `json:"resets_at,omitempty"`
	Model    string     `json:"model,omitempty"`
}

// HandleUsage implements coreusage.Plugin.
func (l *Ledger) HandleUsage(ctx context.Context, record coreusage.Record) {
	if l == nil {
		return
	}
	l.enqueue(newEntry(ctx, record, l.now()))
}

func newEntry(ctx context.Context, record coreusage.Record, now time.Time) entry {
	client := internallogging.GetClientRequestMetadata(ctx)
	session, parent := record.SessionID, record.ParentSessionID
	if session == "" {
		session, parent = client.SessionID, client.ParentSessionID
	}
	started := record.RequestedAt
	if started.IsZero() {
		started = now
	}
	status := record.Fail.StatusCode
	if status == 0 && record.Failed {
		status = internallogging.GetResponseStatus(ctx)
	}
	alias := record.Alias
	if alias == record.Model {
		alias = ""
	}
	responseModel := record.ResponseModel
	if responseModel == record.Model {
		responseModel = ""
	}
	breakdown := coreusage.EnsureTokenBreakdownForProvider(record.Detail, record.Provider, record.ExecutorType).TokenBreakdown
	e := entry{
		ID:            record.RequestID,
		Trace:         record.TraceID,
		ResponseID:    clip(record.Detail.ResponseID),
		Time:          started.UTC().Truncate(time.Millisecond),
		LatencyMs:     record.Latency.Milliseconds(),
		TTFTMs:        record.TTFT.Milliseconds(),
		Provider:      record.Provider,
		Auth:          record.AuthID,
		Model:         clip(record.Model),
		Alias:         clip(alias),
		ResponseModel: clip(responseModel),
		Effort:        clip(record.ReasoningEffort),
		Tier:          clip(record.ServiceTier),
		ResponseTier:  clip(record.ResponseServiceTier),
		Session:       clip(session),
		Parent:        clip(parent),
		Endpoint:      clip(internallogging.GetEndpoint(ctx)),
		Stream:        record.Stream || coreusage.StreamFromContext(ctx),
		ClientIP:      clip(client.ClientIP),
		UserAgent:     clip(client.UserAgent),
		Failed:        record.Failed,
		Status:        status,
		Tokens: tokens{
			Input:        breakdown.Input.UncachedTokens,
			CacheRead:    breakdown.Input.CacheReadTokens,
			CacheWrite:   breakdown.Input.CacheWriteTokens,
			CacheWrite1h: record.Detail.CacheCreation1hTokens,
			Output:       breakdown.Output.TotalTokens,
			Reasoning:    breakdown.Output.ReasoningTokens,
			Unclassified: breakdown.UnclassifiedTokens,
			Total:        breakdown.TotalTokens,
		},
	}
	for _, w := range auth.QuotaWindowsFromHeaders(record.Provider, record.ResponseHeaders, now) {
		out := window{Name: w.Name, Seconds: w.WindowSeconds, Used: w.UsedPercent, Model: w.Model}
		if !w.ResetsAt.IsZero() {
			resetsAt := w.ResetsAt.UTC().Truncate(time.Second)
			out.ResetsAt = &resetsAt
		}
		e.Windows = append(e.Windows, out)
	}
	return e
}

func clip(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > maxFieldLength {
		return strings.ToValidUTF8(s[:maxFieldLength], "")
	}
	return s
}
