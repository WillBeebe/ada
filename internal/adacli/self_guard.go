package adacli

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/WillBeebe/ada/adapters/self/localstore"
	"github.com/WillBeebe/ada/self"
)

type roRevocationStore struct{ inner self.RevocationStore }

func (roRevocationStore) PutRevocation(context.Context, self.RevocationRecord) error {
	return self.NewError(self.DiagUnavailable, "read-only self session", self.ErrUnavailable)
}

func (r roRevocationStore) ListRevocations(ctx context.Context, s self.Subject, p string) ([]self.RevocationRecord, error) {
	return r.inner.ListRevocations(ctx, s, p)
}

func (r roRevocationStore) RevocationWatermark(ctx context.Context, s self.Subject, p string) (string, error) {
	return r.inner.RevocationWatermark(ctx, s, p)
}

type selfHostSessionFile struct {
	Schema         int                     `json:"schema"`
	Binding        self.ReadingBinding     `json:"binding"`
	HostState      self.HostState          `json:"hostState"`
	Ledger         self.LiveLedgerSnapshot `json:"ledger"`
	LedgerIsolated bool                    `json:"ledgerIsolated,omitempty"`
	Limits         self.Limits             `json:"limits"`
}

func checkNoSymlink(path string, wantDir bool) error {
	info, err := os.Lstat(path)
	if err != nil {
		return self.NewError(self.DiagUnavailable, "self inspection requires an initialized host state directory", self.ErrUnavailable)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return self.NewError(self.DiagUnavailable, "invalid host self inspection path", self.ErrUnavailable)
	}
	if wantDir {
		if !info.IsDir() {
			return self.NewError(self.DiagUnavailable, "invalid host self inspection path", self.ErrUnavailable)
		}
	} else if !info.Mode().IsRegular() {
		return self.NewError(self.DiagUnavailable, "invalid host self inspection path", self.ErrUnavailable)
	}
	return nil
}

func readLocalSelfSession(sessPath string, now time.Time) (selfHostSessionFile, [sha256.Size]byte, error) {
	var zero selfHostSessionFile
	var zeroDig [sha256.Size]byte
	linfo, err := os.Lstat(sessPath)
	if err != nil {
		return zero, zeroDig, self.NewError(self.DiagUnavailable, "self inspection requires an initialized host state directory", self.ErrUnavailable)
	}
	if !linfo.Mode().IsRegular() {
		return zero, zeroDig, self.NewError(self.DiagUnavailable, "invalid host self inspection path", self.ErrUnavailable)
	}
	if linfo.Size() > int64(self.MaxObjectBytes) {
		return zero, zeroDig, self.NewError(self.DiagBudgetExceeded, "host self session exceeds MaxObjectBytes", self.ErrUnavailable)
	}
	f, err := os.Open(sessPath)
	if err != nil {
		return zero, zeroDig, self.NewError(self.DiagUnavailable, "open host self session failed", self.ErrUnavailable)
	}
	defer func() { _ = f.Close() }()
	finfo, err := f.Stat()
	if err != nil || !finfo.Mode().IsRegular() || !os.SameFile(linfo, finfo) {
		return zero, zeroDig, self.NewError(self.DiagUnavailable, "invalid host self inspection path", self.ErrUnavailable)
	}
	raw, err := io.ReadAll(io.LimitReader(f, int64(self.MaxObjectBytes)+1))
	if err != nil {
		return zero, zeroDig, self.NewError(self.DiagUnavailable, "read host self session failed", self.ErrUnavailable)
	}
	if len(raw) > self.MaxObjectBytes {
		return zero, zeroDig, self.NewError(self.DiagBudgetExceeded, "host self session exceeds MaxObjectBytes", self.ErrUnavailable)
	}
	var sf selfHostSessionFile
	if err := self.DecodeStrictJSON(raw, &sf); err != nil {
		return zero, zeroDig, self.NewError(self.DiagUnavailable, "invalid host self session", self.ErrUnavailable)
	}
	if sf.Schema != self.SchemaVersion {
		return zero, zeroDig, self.NewError(self.DiagUnavailable, "unsupported host self session schema", self.ErrUnavailable)
	}
	if sf.Binding.ValidUntil.IsZero() || !now.UTC().Before(sf.Binding.ValidUntil.UTC()) {
		return zero, zeroDig, self.NewError(self.DiagPinChanged, "host self session binding expired", self.ErrConflict)
	}
	return sf, sha256.Sum256(raw), nil
}

// localSelfSessionGuard coordinates read-only CLI inspection with an external
// host process that atomically replaces stateDir/self-session.json via rename
// while holding LOCK_EX on stateDir/self-session.lock (never unlinked).
type localSelfSessionGuard struct {
	mu            sync.Mutex
	stateDir      string
	lockPath      string
	sessPath      string
	hasInitial    bool
	initialDigest [sha256.Size]byte
	current       *selfHostSessionFile
	extras        map[string]pinnedOptionalFile
}

func acquireSharedSessionLock(ctx context.Context, lockPath string) (*os.File, error) {
	if linfo, err := os.Lstat(lockPath); err == nil {
		if !linfo.Mode().IsRegular() {
			return nil, self.NewError(self.DiagUnavailable, "invalid host self session lock path", self.ErrUnavailable)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, self.NewError(self.DiagUnavailable, "stat host self session lock failed", self.ErrUnavailable)
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, self.NewError(self.DiagUnavailable, "open host self session lock failed", self.ErrUnavailable)
	}
	linfo, lerr := os.Lstat(lockPath)
	finfo, ferr := f.Stat()
	if lerr != nil || ferr != nil || !linfo.Mode().IsRegular() || !os.SameFile(linfo, finfo) {
		_ = f.Close()
		return nil, self.NewError(self.DiagUnavailable, "host self session lock changed or symlinked", self.ErrUnavailable)
	}
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB)
		if err == nil {
			return f, nil
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
			_ = f.Close()
			return nil, self.NewError(self.DiagUnavailable, "lock host self session failed", self.ErrUnavailable)
		}
		timer := time.NewTimer(2 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			_ = f.Close()
			return nil, self.NewError(self.DiagOutcomeUncertain, "timed out waiting for host self session lock", self.ErrOutcomeUncertain)
		case <-timer.C:
		}
	}
}

func (g *localSelfSessionGuard) run(ctx context.Context, fn func(selfHostSessionFile) error) error {
	if err := ctx.Err(); err != nil {
		return self.NewError(self.DiagUnavailable, "self session cancelled", self.ErrUnavailable)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := checkNoSymlink(g.stateDir, true); err != nil {
		return err
	}
	lf, err := acquireSharedSessionLock(ctx, g.lockPath)
	if err != nil {
		return err
	}
	defer func() {
		_ = syscall.Flock(int(lf.Fd()), syscall.LOCK_UN)
		_ = lf.Close()
	}()
	sf, dig, err := readLocalSelfSession(g.sessPath, time.Now().UTC())
	if err != nil {
		return err
	}
	if !g.hasInitial {
		g.initialDigest = dig
		g.hasInitial = true
	} else if dig != g.initialDigest {
		return self.NewError(self.DiagPinChanged, "host self session changed during read", self.ErrConflict)
	}
	if err := g.verifyExtrasLocked(); err != nil {
		return err
	}
	g.current = &sf
	defer func() { g.current = nil }()
	return fn(sf)
}

type guardedSelfWriter struct {
	ctx   context.Context
	out   io.Writer
	guard atomic.Pointer[localSelfSessionGuard]
}

func (w *guardedSelfWriter) Write(p []byte) (int, error) {
	g := w.guard.Load()
	if g == nil {
		return 0, self.NewError(self.DiagUnavailable, "self output missing admission guard", self.ErrUnavailable)
	}
	var written int
	err := g.run(w.ctx, func(selfHostSessionFile) error {
		var werr error
		written, werr = w.out.Write(p)
		return werr
	})
	return written, err
}

func runLocalSelf(ctx context.Context, out io.Writer, opts selfCLIOptions, stateDir string, args []string) error {
	gw := &guardedSelfWriter{ctx: ctx, out: out}
	opts.OpenWithOptions = func(openCtx context.Context, parsed selfCLIOptions) (*selfCLISession, error) {
		sess, guard, err := openLocalSelfSessionWithOptions(openCtx, stateDir, parsed)
		if err != nil {
			return nil, err
		}
		gw.guard.Store(guard)
		return sess, nil
	}
	return runSelfArgs(ctx, gw, opts, args)
}

func openLocalSelfSessionWithGuard(ctx context.Context, stateDir string) (*selfCLISession, *localSelfSessionGuard, error) {
	return openLocalSelfSessionWithOptions(ctx, stateDir, selfCLIOptions{EnableSelf: true})
}

func openLocalSelfSessionWithOptions(ctx context.Context, stateDir string, opts selfCLIOptions) (*selfCLISession, *localSelfSessionGuard, error) {
	if strings.TrimSpace(stateDir) == "" {
		return nil, nil, self.NewError(self.DiagUnavailable, "self inspection requires -state-dir with a host-authenticated session", self.ErrUnavailable)
	}
	selfDir := filepath.Join(stateDir, "self")
	sessPath := filepath.Join(stateDir, "self-session.json")
	for _, check := range []struct {
		p   string
		dir bool
	}{
		{stateDir, true},
		{selfDir, true},
		{filepath.Join(selfDir, "heads"), true},
		{filepath.Join(selfDir, "bridge"), true},
		{sessPath, false},
	} {
		if err := checkNoSymlink(check.p, check.dir); err != nil {
			return nil, nil, err
		}
	}
	guard := &localSelfSessionGuard{
		stateDir: stateDir,
		lockPath: filepath.Join(stateDir, "self-session.lock"),
		sessPath: sessPath,
	}
	var sf selfHostSessionFile
	if err := guard.run(ctx, func(loaded selfHostSessionFile) error {
		sf = loaded
		return nil
	}); err != nil {
		return nil, nil, err
	}
	clock := func() time.Time { return time.Now().UTC() }
	store, err := localstore.Open(selfDir, localstore.WithClock(clock))
	if err != nil {
		return nil, nil, err
	}
	pubCfg, err := localstore.NewLocalPublisherConfig(store, nil)
	if err != nil {
		_ = store.Close()
		return nil, nil, err
	}
	pubCfg.Clock = clock
	pub, err := self.NewLocalPublisher(pubCfg)
	if err != nil {
		_ = store.Close()
		return nil, nil, err
	}
	if opts.EnableSelfDev || opts.EnableSelfReflection {
		return openLocalSelfHostSession(ctx, stateDir, opts, sf, store, pubCfg, pub, guard, clock)
	}
	reader, err := self.NewSelfReader(self.ReaderConfig{
		Flags:          self.FeatureFlags{Enabled: true},
		Generations:    pub.ReadOnly(),
		Revocations:    roRevocationStore{inner: pubCfg.Revocations},
		LedgerIsolated: sf.LedgerIsolated,
		Clock:          clock,
		AdmissionGuard: func(gctx context.Context, _ self.Audience, checkAndEmit func() error) error {
			return guard.run(gctx, func(selfHostSessionFile) error {
				return checkAndEmit()
			})
		},
		LiveHostState: func(context.Context, self.Audience) (self.HostState, error) {
			if guard.current == nil {
				return self.HostState{}, self.NewError(self.DiagOutcomeUncertain, "live host state requested outside admission guard", self.ErrOutcomeUncertain)
			}
			return guard.current.HostState.Clone(), nil
		},
		LiveLedger: func(context.Context, self.Audience) (self.LiveLedgerSnapshot, bool, error) {
			if guard.current == nil {
				return self.LiveLedgerSnapshot{}, false, self.NewError(self.DiagOutcomeUncertain, "live ledger requested outside admission guard", self.ErrOutcomeUncertain)
			}
			return guard.current.Ledger.Clone(), guard.current.Ledger.Checkpoint != "", nil
		},
	})
	if err != nil {
		_ = store.Close()
		return nil, nil, err
	}
	exp, err := self.NewSelfExplainer(self.ExplainerConfig{Reader: reader})
	if err != nil {
		_ = reader.Close()
		_ = store.Close()
		return nil, nil, err
	}
	lim := sf.Limits
	if lim == (self.Limits{}) {
		lim = sf.Binding.Limits
	}
	if lim == (self.Limits{}) {
		lim = self.DefaultLimits()
	}
	return &selfCLISession{
		Reader:         reader,
		Explainer:      exp,
		Binding:        sf.Binding,
		LedgerIsolated: sf.LedgerIsolated,
		Limits:         lim,
		Close:          func() error { return errors.Join(reader.Close(), store.Close()) },
	}, guard, nil
}
