// Package usageledger appends one JSON line per upstream request to a local
// daily file, so token usage stays countable after the process restarts.
//
// The ledger is an observer: it runs behind the usage queue, never waits on the
// request path, and gives up lines instead of memory when the disk is stuck.
package usageledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	log "github.com/sirupsen/logrus"
)

const (
	// queueSize bounds the lines held while the disk is slow or full: about two
	// hours of steady traffic, a few MB.
	queueSize = 4096
	// batchLines bounds one write.
	batchLines = 256
	// retryDelay spaces attempts while the disk refuses writes.
	retryDelay = 5 * time.Second
	// errorLogInterval keeps a full disk from flooding the log.
	errorLogInterval = time.Minute
)

// file is the part of *os.File the ledger uses.
type file interface {
	io.ReaderAt
	io.Writer
	Stat() (os.FileInfo, error)
	Sync() error
	Close() error
}

// Ledger is a usage plugin that writes every record to dir/YYYY-MM-DD.jsonl (UTC).
type Ledger struct {
	dir      string
	queue    chan []byte
	dropped  atomic.Int64
	stopOnce sync.Once
	stop     chan struct{}
	done     chan struct{}

	now        func() time.Time
	openFile   func(path string) (file, error)
	retryDelay time.Duration
	lastErrLog time.Time
}

type event struct {
	Event string    `json:"event"`
	Time  time.Time `json:"ts"`
	Count int64     `json:"count,omitempty"`
}

// Open starts a ledger in dir. It does not touch the disk itself, so a broken
// disk never fails the caller; the writer reports it and keeps retrying.
func Open(dir string) *Ledger {
	l := newLedger(dir)
	l.start()
	return l
}

func newLedger(dir string) *Ledger {
	return &Ledger{
		dir:        dir,
		queue:      make(chan []byte, queueSize),
		stop:       make(chan struct{}),
		done:       make(chan struct{}),
		now:        time.Now,
		retryDelay: retryDelay,
		openFile: func(path string) (file, error) {
			return os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0o600)
		},
	}
}

// start marks the process start, which shows readers where a gap may be.
func (l *Ledger) start() {
	l.enqueue(event{Event: "start", Time: l.now().UTC()})
	go l.run()
}

// enqueue hands one line to the writer without ever blocking.
func (l *Ledger) enqueue(v any) {
	line, err := json.Marshal(v)
	if err != nil {
		l.dropped.Add(1)
		return
	}
	select {
	case l.queue <- append(line, '\n'):
	default:
		l.dropped.Add(1)
	}
}

func (l *Ledger) run() {
	defer close(l.done)
	for {
		select {
		case line := <-l.queue:
			if !l.writeUntilDone(l.batch(line)) {
				return
			}
		case <-l.stop:
			l.flush()
			return
		}
	}
}

// batch joins line with the lines already waiting behind it.
func (l *Ledger) batch(line []byte) []byte {
	out := append([]byte(nil), line...)
	for range batchLines - 1 {
		select {
		case next := <-l.queue:
			out = append(out, next...)
		default:
			return out
		}
	}
	return out
}

// writeUntilDone retries batch until it is on disk. While it retries, new lines
// wait in the queue. It reports false when the ledger was closed meanwhile.
func (l *Ledger) writeUntilDone(batch []byte) bool {
	for {
		errWrite := l.write(batch, false)
		if errWrite == nil {
			return true
		}
		l.logError(errWrite)
		select {
		case <-time.After(l.retryDelay):
		case <-l.stop:
			if errLast := l.write(batch, true); errLast != nil {
				log.Errorf("usage ledger: lost the last lines at shutdown: %v", errLast)
				return false
			}
			l.flush()
			return false
		}
	}
}

// flush writes what is still queued, once, at shutdown.
func (l *Ledger) flush() {
	for {
		select {
		case line := <-l.queue:
			if err := l.write(l.batch(line), true); err != nil {
				log.Errorf("usage ledger: lost the last lines at shutdown: %v", err)
				return
			}
		default:
			return
		}
	}
}

// write appends batch to today's file. A failed write may leave part of the
// batch behind and is retried whole, so readers deduplicate by record id.
func (l *Ledger) write(batch []byte, sync bool) (err error) {
	dropped := l.dropped.Load()
	if dropped > 0 {
		line, errMarshal := json.Marshal(event{Event: "dropped", Time: l.now().UTC(), Count: dropped})
		if errMarshal != nil {
			return fmt.Errorf("encode drop count: %w", errMarshal)
		}
		batch = append(append(line, '\n'), batch...)
	}
	if errMkdir := os.MkdirAll(l.dir, 0o700); errMkdir != nil {
		return fmt.Errorf("create directory: %w", errMkdir)
	}
	f, err := l.openFile(filepath.Join(l.dir, l.now().UTC().Format("2006-01-02")+".jsonl"))
	if err != nil {
		return fmt.Errorf("open: %w", err)
	}
	defer func() {
		if errClose := f.Close(); errClose != nil && err == nil {
			err = fmt.Errorf("close: %w", errClose)
		}
	}()
	torn, err := endsMidLine(f)
	if err != nil {
		return err
	}
	if torn {
		batch = append([]byte{'\n'}, batch...)
	}
	if _, errWrite := f.Write(batch); errWrite != nil {
		return fmt.Errorf("write: %w", errWrite)
	}
	l.dropped.Add(-dropped)
	if sync {
		if errSync := f.Sync(); errSync != nil {
			return fmt.Errorf("sync: %w", errSync)
		}
	}
	return nil
}

// endsMidLine reports whether a crash or a full disk cut the last line short.
func endsMidLine(f file) (bool, error) {
	info, err := f.Stat()
	if err != nil {
		return false, fmt.Errorf("stat: %w", err)
	}
	if info.Size() == 0 {
		return false, nil
	}
	last := make([]byte, 1)
	if _, errRead := f.ReadAt(last, info.Size()-1); errRead != nil && !errors.Is(errRead, io.EOF) {
		return false, fmt.Errorf("read last byte: %w", errRead)
	}
	return last[0] != '\n', nil
}

func (l *Ledger) logError(err error) {
	now := l.now()
	if !l.lastErrLog.IsZero() && now.Sub(l.lastErrLog) < errorLogInterval {
		return
	}
	l.lastErrLog = now
	log.Errorf("usage ledger: %v (queued=%d dropped=%d)", err, len(l.queue), l.dropped.Load())
}

// Close writes the queued lines and stops the writer, or returns when ctx ends.
func (l *Ledger) Close(ctx context.Context) error {
	if l == nil {
		return nil
	}
	l.stopOnce.Do(func() { close(l.stop) })
	select {
	case <-l.done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("usage ledger: close: %w", ctx.Err())
	}
}
