package localstore

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/WillBeebe/mater/durable"
)

// HookPoint identifies a deterministic lifecycle fault-injection boundary.
type HookPoint string

const (
	HookBeforeStagingWrite  HookPoint = "before_staging_write"
	HookAfterStagingWrite   HookPoint = "after_staging_write"
	HookBeforeManifestFlush HookPoint = "before_manifest_flush"
	HookAfterManifestFlush  HookPoint = "after_manifest_flush"
	HookBeforeIntentRecord  HookPoint = "before_intent_record"
	HookAfterIntentRecord   HookPoint = "after_intent_record"
	HookBeforeHeadReplace   HookPoint = "before_head_replace"
	HookAfterHeadReplace    HookPoint = "after_head_replace"
	HookPostCommitAckLoss   HookPoint = "post_commit_ack_loss"
)

// FaultHook intercepts store lifecycle boundaries in tests.
// Returning a non-nil error aborts at that boundary.
type FaultHook func(ctx context.Context, point HookPoint, target string) error

// StagingCommitGuard verifies a staged temp file before atomic rename.
type StagingCommitGuard func(tempPath, finalTarget string) error

type phaseFaultRule struct {
	targetSubstr string
	err          error
}

// FaultFS wraps a durable.FS (default durable.OSFS{}) to inject deterministic
// failures at any durable.Phase (including Rename vs OpenDir/SyncDir/CloseDir)
// and optional staged-temp-file crash preservation / after-staging hooks.
type FaultFS struct {
	base durable.FS

	mu                 sync.Mutex
	phaseFaults        map[durable.Phase][]phaseFaultRule
	orphanTempOnFail   bool
	afterStagingWrite  func(tempPath, finalTarget string) error
	stagingCommitGuard StagingCommitGuard
}

var _ durable.FS = (*FaultFS)(nil)

// NewFaultFS wraps base (or durable.OSFS{} when nil).
func NewFaultFS(base durable.FS) *FaultFS {
	if base == nil {
		base = durable.OSFS{}
	}
	return &FaultFS{
		base:        base,
		phaseFaults: make(map[durable.Phase][]phaseFaultRule),
	}
}

// SetOrphanTempOnFail preserves temp files on Remove during simulated crashes
// so tests can verify cold-open orphan staging reclamation.
func (f *FaultFS) SetOrphanTempOnFail(v bool) {
	f.mu.Lock()
	f.orphanTempOnFail = v
	f.mu.Unlock()
}

// FailNext arms a one-shot fault on phase when the target path contains
// targetSubstr (empty matches any target).
func (f *FaultFS) FailNext(phase durable.Phase, targetSubstr string, err error) {
	if err == nil {
		return
	}
	f.mu.Lock()
	f.phaseFaults[phase] = append(f.phaseFaults[phase], phaseFaultRule{
		targetSubstr: targetSubstr,
		err:          err,
	})
	f.mu.Unlock()
}

// Clear removes all armed phase faults.
func (f *FaultFS) Clear() {
	f.mu.Lock()
	clear(f.phaseFaults)
	f.mu.Unlock()
}

func (f *FaultFS) setAfterStagingHook(fn func(tempPath, finalTarget string) error) {
	f.mu.Lock()
	f.afterStagingWrite = fn
	f.mu.Unlock()
}

func (f *FaultFS) setStagingCommitGuard(fn StagingCommitGuard) {
	f.mu.Lock()
	f.stagingCommitGuard = fn
	f.mu.Unlock()
}

func (f *FaultFS) popFault(phase durable.Phase, target string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	rules := f.phaseFaults[phase]
	for i, r := range rules {
		if r.targetSubstr == "" || strings.Contains(target, r.targetSubstr) {
			f.phaseFaults[phase] = append(rules[:i], rules[i+1:]...)
			return r.err
		}
	}
	return nil
}

func (f *FaultFS) CreateTemp(dir, pattern string) (durable.TempFile, error) {
	if err := f.popFault(durable.PhaseCreateTemp, filepath.Join(dir, pattern)); err != nil {
		return nil, err
	}
	tf, err := f.base.CreateTemp(dir, pattern)
	if err != nil {
		return nil, err
	}
	return &faultTempFile{fs: f, inner: tf, dir: dir}, nil
}

func (f *FaultFS) Rename(oldpath, newpath string) error {
	f.mu.Lock()
	afterFn := f.afterStagingWrite
	guardFn := f.stagingCommitGuard
	f.mu.Unlock()

	if afterFn != nil {
		if err := afterFn(oldpath, newpath); err != nil {
			return err
		}
	}
	if guardFn != nil {
		if err := guardFn(oldpath, newpath); err != nil {
			return err
		}
	}
	if err := f.popFault(durable.PhaseRename, newpath); err != nil {
		return err
	}
	return f.base.Rename(oldpath, newpath)
}

func (f *FaultFS) Remove(name string) error {
	f.mu.Lock()
	orphan := f.orphanTempOnFail
	f.mu.Unlock()
	if orphan && strings.Contains(filepath.Base(name), ".tmp-") {
		return nil
	}
	return f.base.Remove(name)
}

func (f *FaultFS) OpenDir(dir string) (durable.SyncCloser, error) {
	if err := f.popFault(durable.PhaseOpenDir, dir); err != nil {
		return nil, err
	}
	d, err := f.base.OpenDir(dir)
	if err != nil {
		return nil, err
	}
	return &faultDir{fs: f, inner: d, dir: dir}, nil
}

type faultTempFile struct {
	fs    *FaultFS
	inner durable.TempFile
	dir   string
}

func (t *faultTempFile) Name() string { return t.inner.Name() }

func (t *faultTempFile) Chmod(mode os.FileMode) error {
	if err := t.fs.popFault(durable.PhaseChmod, t.inner.Name()); err != nil {
		return err
	}
	return t.inner.Chmod(mode)
}

func (t *faultTempFile) Write(p []byte) (int, error) {
	if err := t.fs.popFault(durable.PhaseWrite, t.inner.Name()); err != nil {
		return 0, err
	}
	return t.inner.Write(p)
}

func (t *faultTempFile) Sync() error {
	if err := t.fs.popFault(durable.PhaseSyncTemp, t.inner.Name()); err != nil {
		return err
	}
	return t.inner.Sync()
}

func (t *faultTempFile) Close() error {
	if err := t.fs.popFault(durable.PhaseCloseTemp, t.inner.Name()); err != nil {
		_ = t.inner.Close()
		return err
	}
	return t.inner.Close()
}

type faultDir struct {
	fs    *FaultFS
	inner durable.SyncCloser
	dir   string
}

func (d *faultDir) Sync() error {
	if err := d.fs.popFault(durable.PhaseSyncDir, d.dir); err != nil {
		return err
	}
	return d.inner.Sync()
}

func (d *faultDir) Close() error {
	if err := d.fs.popFault(durable.PhaseCloseDir, d.dir); err != nil {
		_ = d.inner.Close()
		return err
	}
	return d.inner.Close()
}
