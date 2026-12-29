// Package fencedstaging implements Mater checkpoint-fenced WAL and injected
// cas.Store backends for tatrix.CASStore without introducing pgwire or
// checkpoint dependencies into package tatrix or cmd/ada.
package fencedstaging

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/ada/tatrix"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/checkpoint"
	"github.com/WillBeebe/pgwire/cas"
	"github.com/WillBeebe/pgwire/cas/wal"
)

const (
	defaultStagingLeaseOwner = "tatrix-staging"
	defaultStagingLeaseTTL   = 30 * time.Second
)

func init() {
	tatrix.RegisterWALStagingDriver(openTransientWALDriver)
}

func openTransientWALDriver(casDir string) (tatrix.StagingFencedDriver, error) {
	baseDir := filepath.Dir(casDir)
	return NewCASStoreWithConfig(baseDir, CASStoreConfig{Backend: tatrix.StagingBackendWAL})
}

// CASStoreConfig configures host-selected backend behavior for Store.
type CASStoreConfig struct {
	Backend              tatrix.StagingBackend
	Store                cas.Store        // required for StagingBackendInjected; host owns Close
	WALDir               string           // optional override for WAL directory (default: <dir>/cas/wal)
	Scope                mater.Scope      // optional override (default: tatrix.DefaultStagingIndexScope())
	Owner                string           // lease owner label (default: "tatrix-staging")
	LeaseTTL             time.Duration    // lease TTL (default: 30s)
	Clock                func() time.Time // optional deterministic clock
	ReconcileTimeout     time.Duration    // optional override for checkpoint auto read-back
	DisableAutoReconcile bool             // if true, passes checkpoint.WithReconcileTimeout(0)
	StrictLease          bool             // if true, commits require an explicit bound lease via AcquireIndexLease/SetIndexLease
	BeforeIndexCommit    func(idx tatrix.StagingIndex, writtenPin *tatrix.CandidatePin) error
}

// Store wraps *tatrix.CASStore with Mater checkpoint-fenced WAL or injected
// pgwire/cas.Store StagingIndex persistence.
type Store struct {
	*tatrix.CASStore

	dir          string
	mu           sync.Mutex
	cfg          CASStoreConfig
	hasCfg       bool
	customWALDir bool
	closed       bool
	ownedWAL     *wal.CASStore
	ckpt         *checkpoint.Store
	lease        *checkpoint.Lease
}

type pendingAmbiguousWrite struct {
	SchemaVersion   int         `json:"schema_version"`
	Scope           mater.Scope `json:"scope"`
	ExpectedVersion uint64      `json:"expected_version"`
	LogicalRevision uint64      `json:"logical_revision"`
	PayloadDigest   string      `json:"payload_digest"`
	LastOperation   string      `json:"last_operation"`
	Payload         []byte      `json:"payload"`
}

// NewCASStoreWithConfig creates a fenced Store with an explicitly host-selected backend.
// For StagingBackendInjected, the caller retains ownership of opening and closing cfg.Store.
// For StagingBackendWAL, the returned Store owns its local WAL handle and callers
// should call Close() when done.
func NewCASStoreWithConfig(baseDir string, cfg CASStoreConfig) (*Store, error) {
	if strings.TrimSpace(baseDir) == "" {
		return nil, fmt.Errorf("%w: empty base directory", tatrix.ErrUnsupportedBackend)
	}
	casDir := filepath.Join(baseDir, "cas")
	if err := os.MkdirAll(casDir, 0700); err != nil {
		return nil, err
	}
	customWALDir := strings.TrimSpace(cfg.WALDir) != ""
	norm := normalizeConfig(casDir, cfg)
	st := &Store{
		dir:          casDir,
		cfg:          norm,
		hasCfg:       true,
		customWALDir: customWALDir,
	}
	switch norm.Backend {
	case tatrix.StagingBackendAuto, tatrix.StagingBackendFile:
		st.CASStore = tatrix.NewCASStoreWithDriver(baseDir, norm.Backend, st)
		return st, nil
	case tatrix.StagingBackendInjected:
		if norm.Store == nil {
			return nil, fmt.Errorf("%w: StagingBackendInjected requires non-nil cas.Store", tatrix.ErrUnsupportedBackend)
		}
		ckpt, err := checkpoint.New(norm.Store, buildCheckpointOptions(norm)...)
		if err != nil {
			return nil, err
		}
		st.ckpt = ckpt
		st.CASStore = tatrix.NewCASStoreWithDriver(baseDir, norm.Backend, st)
		return st, nil
	case tatrix.StagingBackendWAL:
		walDir := norm.WALDir
		if !customWALDir {
			if marker, ok, err := tatrix.ReadStagingBackendMarker(casDir); err == nil && ok && marker.WALSubdir != "" {
				walDir = filepath.Join(casDir, marker.WALSubdir)
			}
		}
		var walOpts []wal.Option
		if norm.Clock != nil {
			walOpts = append(walOpts, wal.WithClock(norm.Clock))
		}
		ws, err := wal.OpenCASStore(walDir, walOpts...)
		if err != nil {
			return nil, fmt.Errorf("tatrix: open staging WAL store: %w", err)
		}
		ckpt, err := checkpoint.New(ws, buildCheckpointOptions(norm)...)
		if err != nil {
			_ = ws.Close()
			return nil, err
		}
		st.ownedWAL = ws
		st.ckpt = ckpt
		st.CASStore = tatrix.NewCASStoreWithDriver(baseDir, norm.Backend, st)
		return st, nil
	default:
		return nil, fmt.Errorf("%w: %q", tatrix.ErrUnsupportedBackend, norm.Backend)
	}
}

// OpenWALCASStore opens a local pgwire WAL-backed staging store under <baseDir>/cas/wal.
// Callers should defer Close().
func OpenWALCASStore(baseDir string, opts ...func(*CASStoreConfig)) (*Store, error) {
	cfg := CASStoreConfig{Backend: tatrix.StagingBackendWAL}
	for _, fn := range opts {
		if fn != nil {
			fn(&cfg)
		}
	}
	cfg.Backend = tatrix.StagingBackendWAL
	return NewCASStoreWithConfig(baseDir, cfg)
}

// WrapCASStore binds a *tatrix.CASStore to a Store wrapper for ReconcilePendingWrite
// and ExportToFileMode on auto-detected directories.
func WrapCASStore(c *tatrix.CASStore) *Store {
	casDir := c.Dir()
	return &Store{
		CASStore: c,
		dir:      casDir,
		cfg:      normalizeConfig(casDir, CASStoreConfig{}),
	}
}

func normalizeConfig(casDir string, cfg CASStoreConfig) CASStoreConfig {
	if cfg.WALDir == "" {
		cfg.WALDir = filepath.Join(casDir, tatrix.DefaultStagingWALSubdir)
	}
	if err := cfg.Scope.Validate(); err != nil {
		cfg.Scope = tatrix.DefaultStagingIndexScope()
	}
	if strings.TrimSpace(cfg.Owner) == "" {
		cfg.Owner = defaultStagingLeaseOwner
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = defaultStagingLeaseTTL
	}
	return cfg
}

func buildCheckpointOptions(cfg CASStoreConfig) []checkpoint.Option {
	var opts []checkpoint.Option
	if cfg.Clock != nil {
		opts = append(opts, checkpoint.WithClock(cfg.Clock))
	}
	if cfg.DisableAutoReconcile {
		opts = append(opts, checkpoint.WithReconcileTimeout(0))
	} else if cfg.ReconcileTimeout > 0 {
		opts = append(opts, checkpoint.WithReconcileTimeout(cfg.ReconcileTimeout))
	}
	return opts
}

// Close closes any internally opened WAL store. It NEVER closes a host-injected cas.Store.
func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	if s.ownedWAL == nil {
		if s.hasCfg && s.cfg.Backend == tatrix.StagingBackendWAL {
			s.closed = true
		}
		return nil
	}
	err := s.ownedWAL.Close()
	s.ownedWAL = nil
	s.ckpt = nil
	s.closed = true
	return err
}

func (s *Store) effectiveScope() mater.Scope {
	if s.hasCfg && s.cfg.Scope.Validate() == nil {
		return s.cfg.Scope
	}
	return tatrix.DefaultStagingIndexScope()
}

func (s *Store) effectiveOwner() string {
	if s.hasCfg && strings.TrimSpace(s.cfg.Owner) != "" {
		return s.cfg.Owner
	}
	return defaultStagingLeaseOwner
}

func (s *Store) effectiveLeaseTTL() time.Duration {
	if s.hasCfg && s.cfg.LeaseTTL > 0 {
		return s.cfg.LeaseTTL
	}
	return defaultStagingLeaseTTL
}

func (s *Store) withCheckpoint(fn func(ckpt *checkpoint.Store) error) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return checkpoint.ErrStoreClosed
	}
	existing := s.ckpt
	customWALDir := s.customWALDir
	cfg := normalizeConfig(s.dir, s.cfg)
	s.mu.Unlock()
	if existing != nil {
		return fn(existing)
	}
	marker, ok, err := tatrix.ReadStagingBackendMarker(s.dir)
	if err != nil {
		return err
	}
	walDir := cfg.WALDir
	if !customWALDir && ok && marker.WALSubdir != "" {
		walDir = filepath.Join(s.dir, marker.WALSubdir)
	}
	var walOpts []wal.Option
	if cfg.Clock != nil {
		walOpts = append(walOpts, wal.WithClock(cfg.Clock))
	}
	ws, err := wal.OpenCASStore(walDir, walOpts...)
	if err != nil {
		return fmt.Errorf("tatrix: open staging WAL store: %w", err)
	}
	defer func() { _ = ws.Close() }()
	ckpt, err := checkpoint.New(ws, buildCheckpointOptions(cfg)...)
	if err != nil {
		return err
	}
	return fn(ckpt)
}

// AcquireIndexLease acquires a monotonic fenced checkpoint lease for this
// store's StagingIndex scope and binds it to s.
func (s *Store) AcquireIndexLease(ctx context.Context, owner string, ttl time.Duration) (checkpoint.Lease, error) {
	if strings.TrimSpace(owner) == "" {
		owner = s.effectiveOwner()
	}
	if ttl <= 0 {
		ttl = s.effectiveLeaseTTL()
	}
	var out checkpoint.Lease
	err := s.withCheckpoint(func(ckpt *checkpoint.Store) error {
		l, err := ckpt.AcquireLease(ctx, checkpoint.LeaseRequest{
			Scope: s.effectiveScope(),
			Owner: owner,
			TTL:   ttl,
		})
		if err != nil {
			return mapCheckpointError(err)
		}
		out = l
		return nil
	})
	if err != nil {
		return checkpoint.Lease{}, err
	}
	s.mu.Lock()
	cp := out
	s.lease = &cp
	s.mu.Unlock()
	return out, nil
}

// SetIndexLease binds an externally acquired (redacted) checkpoint.Lease to s.
func (s *Store) SetIndexLease(lease checkpoint.Lease) {
	s.mu.Lock()
	cp := lease
	s.lease = &cp
	s.mu.Unlock()
}

// IndexLease returns the currently bound redacted checkpoint.Lease, if any.
func (s *Store) IndexLease() (checkpoint.Lease, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lease == nil {
		return checkpoint.Lease{}, false
	}
	return *s.lease, true
}

func (s *Store) leaseForCommit(ctx context.Context, ckpt *checkpoint.Store) (checkpoint.Lease, error) {
	s.mu.Lock()
	bound := s.lease
	strict := s.hasCfg && s.cfg.StrictLease
	s.mu.Unlock()
	if bound != nil {
		return *bound, nil
	}
	if strict {
		return checkpoint.Lease{}, fmt.Errorf("%w: %w: strict lease mode requires AcquireIndexLease before write", tatrix.ErrStagingInvalidLease, checkpoint.ErrInvalidLease)
	}
	l, err := ckpt.AcquireLease(ctx, checkpoint.LeaseRequest{
		Scope: s.effectiveScope(),
		Owner: s.effectiveOwner(),
		TTL:   s.effectiveLeaseTTL(),
	})
	if err != nil {
		return checkpoint.Lease{}, mapCheckpointError(err)
	}
	return l, nil
}

func (s *Store) savePendingAmbiguousWrite(w checkpoint.Write) error {
	rec := pendingAmbiguousWrite{
		SchemaVersion:   tatrix.StagingBackendSchemaVerV1,
		Scope:           w.Scope,
		ExpectedVersion: w.ExpectedVersion,
		LogicalRevision: w.LogicalRevision,
		PayloadDigest:   w.PayloadDigest,
		LastOperation:   w.LastOperation,
		Payload:         append([]byte(nil), w.Payload...),
	}
	return tatrix.SaveJSON(s.PendingWritePath(), rec)
}

func (s *Store) loadPendingAmbiguousWrite() (checkpoint.Write, error) {
	b, err := os.ReadFile(s.PendingWritePath())
	if err != nil {
		return checkpoint.Write{}, err
	}
	var rec pendingAmbiguousWrite
	if err := json.Unmarshal(b, &rec); err != nil {
		return checkpoint.Write{}, fmt.Errorf("tatrix: corrupt pending ambiguous write marker: %w", err)
	}
	if rec.SchemaVersion != tatrix.StagingBackendSchemaVerV1 {
		return checkpoint.Write{}, fmt.Errorf("tatrix: unsupported pending write schema %d", rec.SchemaVersion)
	}
	return checkpoint.Write{
		Scope:           rec.Scope,
		ExpectedVersion: rec.ExpectedVersion,
		LogicalRevision: rec.LogicalRevision,
		PayloadDigest:   rec.PayloadDigest,
		LastOperation:   rec.LastOperation,
		Payload:         rec.Payload,
	}, nil
}

func (s *Store) clearPendingAmbiguousWrite() error {
	if err := os.Remove(s.PendingWritePath()); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// ReconcilePendingWrite resolves a held ambiguous index write via read-back
// against Mater's fenced checkpoint store.
func (s *Store) ReconcilePendingWrite(ctx context.Context) (tatrix.StagingIndex, checkpoint.CommitResult, error) {
	w, err := s.loadPendingAmbiguousWrite()
	if err != nil {
		return tatrix.StagingIndex{}, checkpoint.CommitResult{}, err
	}
	var (
		idx tatrix.StagingIndex
		res checkpoint.CommitResult
	)
	err = s.withCheckpoint(func(ckpt *checkpoint.Store) error {
		r, rErr := ckpt.Reconcile(ctx, w)
		res = r
		if rErr != nil {
			return mapCheckpointError(rErr)
		}
		decoded, dErr := tatrix.DecodeStagingIndexPayload(r.Snapshot.Record.Payload)
		if dErr != nil {
			return dErr
		}
		if _, vErr := tatrix.VerifyReferencedPinObjects(s.dir, decoded); vErr != nil {
			return vErr
		}
		idx = decoded
		return nil
	})
	if err != nil {
		return tatrix.StagingIndex{}, res, err
	}
	if err := s.clearPendingAmbiguousWrite(); err != nil {
		return tatrix.StagingIndex{}, res, err
	}
	return idx, res, nil
}

// FenceAndResolvePendingWrite resolves an unresolved ambiguous write by first
// acquiring a new exclusive fencing lease and then reconciling or retrying.
func (s *Store) FenceAndResolvePendingWrite(ctx context.Context) (tatrix.StagingIndex, checkpoint.CommitResult, error) {
	w, err := s.loadPendingAmbiguousWrite()
	if err != nil {
		return tatrix.StagingIndex{}, checkpoint.CommitResult{}, err
	}
	var (
		idx tatrix.StagingIndex
		res checkpoint.CommitResult
	)
	err = s.withCheckpoint(func(ckpt *checkpoint.Store) error {
		lease, lErr := ckpt.AcquireLease(ctx, checkpoint.LeaseRequest{
			Scope: w.Scope,
			Owner: "tatrix-reconcile-fence",
			TTL:   s.effectiveLeaseTTL(),
		})
		if lErr != nil {
			return mapCheckpointError(lErr)
		}
		r, rErr := ckpt.Reconcile(ctx, w)
		if rErr == nil {
			decoded, dErr := tatrix.DecodeStagingIndexPayload(r.Snapshot.Record.Payload)
			if dErr != nil {
				return dErr
			}
			if _, vErr := tatrix.VerifyReferencedPinObjects(s.dir, decoded); vErr != nil {
				return vErr
			}
			res = r
			idx = decoded
			return nil
		}
		canRetry := (w.ExpectedVersion == 0 && r.ObservedMissing) ||
			(r.Observed != nil && r.Observed.Version == w.ExpectedVersion)
		if !canRetry {
			res = r
			return mapCheckpointError(rErr)
		}
		candidateIdx, dErr := tatrix.DecodeStagingIndexPayload(w.Payload)
		if dErr != nil {
			return dErr
		}
		if _, vErr := tatrix.VerifyReferencedPinObjects(s.dir, candidateIdx); vErr != nil {
			return vErr
		}
		cr, cErr := ckpt.Commit(ctx, lease, w)
		res = cr
		if cErr != nil {
			return mapCheckpointError(cErr)
		}
		confirmed, dErr := tatrix.DecodeStagingIndexPayload(cr.Snapshot.Record.Payload)
		if dErr != nil {
			return dErr
		}
		idx = confirmed
		return nil
	})
	if err != nil {
		return tatrix.StagingIndex{}, res, err
	}
	if err := s.clearPendingAmbiguousWrite(); err != nil {
		return tatrix.StagingIndex{}, res, err
	}
	return idx, res, nil
}

func makeStagingOpID(scope mater.Scope, action string, expectedCASVer uint64, logicalRev uint64, payloadDigest string) string {
	decID := mater.TupleDigest(
		"tatrix.staging-index/v1",
		scope.Tenant,
		scope.Application,
		scope.Subject,
		action,
		fmt.Sprintf("%d", expectedCASVer),
		fmt.Sprintf("%d", logicalRev),
		payloadDigest,
	)
	return mater.OperationID(decID, "index")
}

func (s *Store) loadFencedSnapshot(ctx context.Context, ckpt *checkpoint.Store, controlDigest string) (tatrix.StagingIndex, checkpoint.Snapshot, bool, error) {
	snap, err := ckpt.Load(ctx, s.effectiveScope())
	if err != nil {
		if errors.Is(err, checkpoint.ErrMissing) {
			return tatrix.StagingIndex{}, checkpoint.Snapshot{}, false, nil
		}
		return tatrix.StagingIndex{}, checkpoint.Snapshot{}, false, mapCheckpointError(err)
	}
	idx, err := tatrix.DecodeStagingIndexPayload(snap.Record.Payload)
	if err != nil {
		return tatrix.StagingIndex{}, checkpoint.Snapshot{}, false, err
	}
	if idx.ControlDigest != "" && controlDigest != "" && idx.ControlDigest != controlDigest {
		return tatrix.StagingIndex{}, checkpoint.Snapshot{}, false, fmt.Errorf("tatrix: frozen control digest mutated: %s != %s", controlDigest, idx.ControlDigest)
	}
	return idx, snap, true, nil
}

func (s *Store) commitFencedIndex(
	ctx context.Context,
	ckpt *checkpoint.Store,
	action string,
	expectedCASVer uint64,
	nextIdx tatrix.StagingIndex,
	writtenPin *tatrix.CandidatePin,
) (tatrix.StagingIndex, checkpoint.CommitResult, error) {
	if s.hasCfg && s.cfg.BeforeIndexCommit != nil {
		if err := s.cfg.BeforeIndexCommit(nextIdx, writtenPin); err != nil {
			return tatrix.StagingIndex{}, checkpoint.CommitResult{}, err
		}
	}
	raw, digest, err := tatrix.EncodeStagingIndexPayload(nextIdx)
	if err != nil {
		return tatrix.StagingIndex{}, checkpoint.CommitResult{}, err
	}
	lease, err := s.leaseForCommit(ctx, ckpt)
	if err != nil {
		return tatrix.StagingIndex{}, checkpoint.CommitResult{}, err
	}
	scope := s.effectiveScope()
	w := checkpoint.Write{
		Scope:           scope,
		ExpectedVersion: expectedCASVer,
		LogicalRevision: nextIdx.Version,
		PayloadDigest:   digest,
		LastOperation:   makeStagingOpID(scope, action, expectedCASVer, nextIdx.Version, digest),
		Payload:         raw,
	}
	res, err := ckpt.Commit(ctx, lease, w)
	if err != nil {
		if errors.Is(err, checkpoint.ErrUncertainCommit) {
			if saveErr := s.savePendingAmbiguousWrite(w); saveErr != nil {
				return tatrix.StagingIndex{}, res, errors.Join(mapCheckpointError(err), fmt.Errorf("tatrix: persist pending ambiguous write hold: %w", saveErr))
			}
		}
		return tatrix.StagingIndex{}, res, mapCheckpointError(err)
	}
	confirmed, err := tatrix.DecodeStagingIndexPayload(res.Snapshot.Record.Payload)
	if err != nil {
		return tatrix.StagingIndex{}, res, err
	}
	return confirmed, res, nil
}

func (s *Store) loadOrInitInCheckpoint(ctx context.Context, ckpt *checkpoint.Store, controlDigest string) (tatrix.StagingIndex, checkpoint.Snapshot, error) {
	idx, snap, found, err := s.loadFencedSnapshot(ctx, ckpt, controlDigest)
	if err != nil {
		return tatrix.StagingIndex{}, checkpoint.Snapshot{}, err
	}
	if found {
		return idx, snap, nil
	}
	initIdx, ctrlPin := tatrix.NewControlBaseline(controlDigest)
	if _, err := tatrix.WriteAndVerifyPinObject(s.dir, ctrlPin); err != nil {
		return tatrix.StagingIndex{}, checkpoint.Snapshot{}, err
	}
	confirmed, res, err := s.commitFencedIndex(ctx, ckpt, "init", 0, initIdx, &ctrlPin)
	if err != nil {
		if errors.Is(err, tatrix.ErrCASConflict) {
			idx2, snap2, found2, err2 := s.loadFencedSnapshot(ctx, ckpt, controlDigest)
			if err2 == nil && found2 {
				return idx2, snap2, nil
			}
		}
		return tatrix.StagingIndex{}, checkpoint.Snapshot{}, err
	}
	return confirmed, res.Snapshot, nil
}

// LoadOrInit implements tatrix.StagingFencedDriver.
func (s *Store) LoadOrInit(controlDigest string) (tatrix.StagingIndex, error) {
	if err := os.MkdirAll(s.dir, 0700); err != nil {
		return tatrix.StagingIndex{}, err
	}
	if err := s.RequireNoPendingAmbiguousWrite(); err != nil {
		return tatrix.StagingIndex{}, err
	}
	backend, err := s.Backend()
	if err != nil {
		return tatrix.StagingIndex{}, err
	}
	if backend == tatrix.StagingBackendFile {
		return s.CASStore.LoadOrInit(controlDigest)
	}
	var outIdx tatrix.StagingIndex
	err = s.withCheckpoint(func(ckpt *checkpoint.Store) error {
		idx, _, lErr := s.loadOrInitInCheckpoint(context.Background(), ckpt, controlDigest)
		if lErr != nil {
			return lErr
		}
		outIdx = idx
		return nil
	})
	return outIdx, err
}

// PinCandidateCAS delegates to PinCandidateWithPatchCAS with no patch digest.
func (s *Store) PinCandidateCAS(
	expectedVersion uint64,
	n tatrix.Node,
	parentPinDigest string,
	candidateName string,
	combinedFromPins []string,
) (tatrix.StagingIndex, tatrix.CandidatePin, error) {
	return s.PinCandidateWithPatchCAS(expectedVersion, n, parentPinDigest, candidateName, "", combinedFromPins)
}

// PinCandidateWithPatchCAS implements tatrix.StagingFencedDriver.
func (s *Store) PinCandidateWithPatchCAS(
	expectedVersion uint64,
	n tatrix.Node,
	parentPinDigest string,
	candidateName string,
	patchDigest string,
	combinedFromPins []string,
) (tatrix.StagingIndex, tatrix.CandidatePin, error) {
	if err := os.MkdirAll(s.dir, 0700); err != nil {
		return tatrix.StagingIndex{}, tatrix.CandidatePin{}, err
	}
	if err := s.RequireNoPendingAmbiguousWrite(); err != nil {
		return tatrix.StagingIndex{}, tatrix.CandidatePin{}, err
	}
	backend, err := s.Backend()
	if err != nil {
		return tatrix.StagingIndex{}, tatrix.CandidatePin{}, err
	}
	if backend == tatrix.StagingBackendFile {
		return s.CASStore.PinCandidateWithPatchCAS(expectedVersion, n, parentPinDigest, candidateName, patchDigest, combinedFromPins)
	}
	var (
		outIdx tatrix.StagingIndex
		outPin tatrix.CandidatePin
	)
	err = s.withCheckpoint(func(ckpt *checkpoint.Store) error {
		idx, snap, err := s.loadOrInitInCheckpoint(context.Background(), ckpt, "")
		if err != nil {
			return err
		}
		nextIdx, pin, mutated, err := tatrix.PreparePinTransition(idx, expectedVersion, n, parentPinDigest, candidateName, patchDigest, combinedFromPins)
		if err != nil {
			return err
		}
		if !mutated {
			if _, err := tatrix.VerifyPinObjectOnDisk(s.dir, pin); err != nil {
				return err
			}
			outIdx = nextIdx
			outPin = pin
			return nil
		}
		if _, err := tatrix.WriteAndVerifyPinObject(s.dir, pin); err != nil {
			return err
		}
		confirmed, _, err := s.commitFencedIndex(context.Background(), ckpt, "pin:"+pin.PinDigest, snap.Version, nextIdx, &pin)
		if err != nil {
			return err
		}
		outIdx = confirmed
		outPin = pin
		return nil
	})
	return outIdx, outPin, err
}

// AdoptCAS implements tatrix.StagingFencedDriver.
func (s *Store) AdoptCAS(expectedVersion uint64, pinDigest string) (tatrix.StagingIndex, tatrix.CandidatePin, error) {
	if err := os.MkdirAll(s.dir, 0700); err != nil {
		return tatrix.StagingIndex{}, tatrix.CandidatePin{}, err
	}
	if err := s.RequireNoPendingAmbiguousWrite(); err != nil {
		return tatrix.StagingIndex{}, tatrix.CandidatePin{}, err
	}
	backend, err := s.Backend()
	if err != nil {
		return tatrix.StagingIndex{}, tatrix.CandidatePin{}, err
	}
	if backend == tatrix.StagingBackendFile {
		return s.CASStore.AdoptCAS(expectedVersion, pinDigest)
	}
	var (
		outIdx tatrix.StagingIndex
		outPin tatrix.CandidatePin
	)
	err = s.withCheckpoint(func(ckpt *checkpoint.Store) error {
		idx, snap, err := s.loadOrInitInCheckpoint(context.Background(), ckpt, "")
		if err != nil {
			return err
		}
		nextIdx, pin, superseded, err := tatrix.PrepareAdoptTransition(idx, expectedVersion, pinDigest)
		if err != nil {
			return err
		}
		if _, err := tatrix.VerifyPinObjectOnDisk(s.dir, pin); err != nil {
			return err
		}
		for _, sp := range superseded {
			if _, err := tatrix.VerifyPinObjectOnDisk(s.dir, sp); err != nil {
				return err
			}
		}
		confirmed, _, err := s.commitFencedIndex(context.Background(), ckpt, "adopt:"+pinDigest, snap.Version, nextIdx, nil)
		if err != nil {
			return err
		}
		outIdx = confirmed
		outPin = pin
		return nil
	})
	return outIdx, outPin, err
}

// RollbackCAS implements tatrix.StagingFencedDriver.
func (s *Store) RollbackCAS(
	expectedVersion uint64,
	targetPinOrNode string,
	reason string,
	parentEdgesByNode map[string][]string,
) (tatrix.StagingIndex, tatrix.CandidatePin, []string, error) {
	if err := os.MkdirAll(s.dir, 0700); err != nil {
		return tatrix.StagingIndex{}, tatrix.CandidatePin{}, nil, err
	}
	if err := s.RequireNoPendingAmbiguousWrite(); err != nil {
		return tatrix.StagingIndex{}, tatrix.CandidatePin{}, nil, err
	}
	backend, err := s.Backend()
	if err != nil {
		return tatrix.StagingIndex{}, tatrix.CandidatePin{}, nil, err
	}
	if backend == tatrix.StagingBackendFile {
		return s.CASStore.RollbackCAS(expectedVersion, targetPinOrNode, reason, parentEdgesByNode)
	}
	var (
		outIdx   tatrix.StagingIndex
		outPin   tatrix.CandidatePin
		outStale []string
	)
	err = s.withCheckpoint(func(ckpt *checkpoint.Store) error {
		idx, snap, err := s.loadOrInitInCheckpoint(context.Background(), ckpt, "")
		if err != nil {
			return err
		}
		nextIdx, target, staleList, _, err := tatrix.PrepareRollbackTransition(idx, expectedVersion, targetPinOrNode, reason, parentEdgesByNode)
		if err != nil {
			return err
		}
		if _, err := tatrix.VerifyPinObjectOnDisk(s.dir, target); err != nil {
			return err
		}
		for _, ap := range nextIdx.ActivePins {
			if p, ok := nextIdx.Pins[ap]; ok {
				if _, err := tatrix.VerifyPinObjectOnDisk(s.dir, p); err != nil {
					return err
				}
			}
		}
		confirmed, _, err := s.commitFencedIndex(context.Background(), ckpt, "rollback:"+target.PinDigest, snap.Version, nextIdx, nil)
		if err != nil {
			return err
		}
		outIdx = confirmed
		outPin = target
		outStale = staleList
		return nil
	})
	return outIdx, outPin, outStale, err
}

// VerifyAllObjects implements tatrix.StagingFencedDriver.
func (s *Store) VerifyAllObjects(ctx context.Context) (tatrix.PinAuditReport, error) {
	if err := s.RequireNoPendingAmbiguousWrite(); err != nil {
		return tatrix.PinAuditReport{}, err
	}
	backend, err := s.Backend()
	if err != nil {
		return tatrix.PinAuditReport{}, err
	}
	if backend == tatrix.StagingBackendFile {
		return s.CASStore.VerifyAllObjects(ctx)
	}
	var idx tatrix.StagingIndex
	err = s.withCheckpoint(func(ckpt *checkpoint.Store) error {
		loaded, _, found, err := s.loadFencedSnapshot(ctx, ckpt, "")
		if err != nil {
			return err
		}
		if !found {
			return checkpoint.ErrMissing
		}
		idx = loaded
		return nil
	})
	if err != nil {
		return tatrix.PinAuditReport{}, err
	}
	return tatrix.VerifyReferencedPinObjects(s.dir, idx)
}

// EnableWALStagingBackend migrates a campaign directory's mutable staging index
// (if an existing file-mode index.json is present) into the local WAL backend
// and switches <dir>/cas/backend.json to "wal".
func EnableWALStagingBackend(ctx context.Context, baseDir string) (tatrix.MigrationReport, error) {
	casDir := filepath.Join(baseDir, "cas")
	if err := os.MkdirAll(casDir, 0700); err != nil {
		return tatrix.MigrationReport{}, err
	}
	fileStore, err := NewCASStoreWithConfig(baseDir, CASStoreConfig{Backend: tatrix.StagingBackendFile})
	if err != nil {
		return tatrix.MigrationReport{}, err
	}
	if err := fileStore.RequireNoPendingAmbiguousWrite(); err != nil {
		return tatrix.MigrationReport{}, err
	}
	existingMarker, hasMarker, err := tatrix.ReadStagingBackendMarker(casDir)
	if err != nil {
		return tatrix.MigrationReport{}, err
	}
	fromBackend := tatrix.StagingBackendFile
	if hasMarker {
		fromBackend = existingMarker.Backend
	}

	var audit tatrix.PinAuditReport
	b, readErr := os.ReadFile(fileStore.IndexPath())
	switch {
	case readErr == nil:
		var idx tatrix.StagingIndex
		if err := json.Unmarshal(b, &idx); err != nil {
			return tatrix.MigrationReport{}, fmt.Errorf("tatrix: corrupt file staging index before WAL migration: %w", err)
		}
		tatrix.NormalizeStagingIndex(&idx)
		a, err := tatrix.VerifyReferencedPinObjects(casDir, idx)
		if err != nil {
			return tatrix.MigrationReport{}, err
		}
		audit = a

		var walOpts []func(*CASStoreConfig)
		if hasMarker && existingMarker.WALSubdir != "" {
			walOpts = append(walOpts, func(cfg *CASStoreConfig) {
				cfg.WALDir = filepath.Join(casDir, existingMarker.WALSubdir)
			})
		}
		walStore, err := OpenWALCASStore(baseDir, walOpts...)
		if err != nil {
			return tatrix.MigrationReport{}, err
		}
		defer func() { _ = walStore.Close() }()

		err = walStore.withCheckpoint(func(ckpt *checkpoint.Store) error {
			existingIdx, existingSnap, found, err := walStore.loadFencedSnapshot(ctx, ckpt, idx.ControlDigest)
			if err != nil {
				return err
			}
			var expectedCASVer uint64
			if found {
				if existingIdx.Version > idx.Version {
					return fmt.Errorf("%w: WAL staging index v%d is newer than file index v%d", tatrix.ErrCASConflict, existingIdx.Version, idx.Version)
				}
				if existingIdx.Version == idx.Version {
					if existingSnap.Record.PayloadDigest == audit.IndexDigest {
						rbAudit, err := tatrix.VerifyReferencedPinObjects(casDir, existingIdx)
						if err != nil {
							return err
						}
						audit = rbAudit
						return nil
					}
					return fmt.Errorf("%w: divergent WAL vs file staging index at v%d", tatrix.ErrCASConflict, idx.Version)
				}
				expectedCASVer = existingSnap.Version
			}
			confirmed, _, err := walStore.commitFencedIndex(ctx, ckpt, "migrate-to-wal", expectedCASVer, idx, nil)
			if err != nil {
				return err
			}
			readBack, _, foundRB, err := walStore.loadFencedSnapshot(ctx, ckpt, idx.ControlDigest)
			if err != nil || !foundRB {
				return fmt.Errorf("tatrix: WAL migration read-back failed: found=%v err=%v", foundRB, err)
			}
			rbAudit, err := tatrix.VerifyReferencedPinObjects(casDir, readBack)
			if err != nil {
				return err
			}
			if rbAudit.IndexDigest != audit.IndexDigest || rbAudit.PinCount != audit.PinCount || confirmed.Version != idx.Version {
				return fmt.Errorf("tatrix: WAL migration digest/count mismatch")
			}
			audit = rbAudit
			return nil
		})
		if err != nil {
			return tatrix.MigrationReport{}, err
		}
	case os.IsNotExist(readErr):
		if fromBackend == tatrix.StagingBackendWAL {
			var walOpts []func(*CASStoreConfig)
			if existingMarker.WALSubdir != "" {
				walOpts = append(walOpts, func(cfg *CASStoreConfig) {
					cfg.WALDir = filepath.Join(casDir, existingMarker.WALSubdir)
				})
			}
			walStore, err := OpenWALCASStore(baseDir, walOpts...)
			if err != nil {
				return tatrix.MigrationReport{}, err
			}
			defer func() { _ = walStore.Close() }()
			a, vErr := walStore.VerifyAllObjects(ctx)
			if vErr != nil && !errors.Is(vErr, checkpoint.ErrMissing) {
				return tatrix.MigrationReport{}, vErr
			}
			if vErr == nil {
				audit = a
			}
			return tatrix.MigrationReport{
				FromBackend: tatrix.StagingBackendWAL,
				ToBackend:   tatrix.StagingBackendWAL,
				Audit:       audit,
			}, nil
		}
		walStore, err := OpenWALCASStore(baseDir)
		if err != nil {
			return tatrix.MigrationReport{}, err
		}
		if err := walStore.Close(); err != nil {
			return tatrix.MigrationReport{}, err
		}
	default:
		return tatrix.MigrationReport{}, readErr
	}

	walSubdir := tatrix.DefaultStagingWALSubdir
	if hasMarker && existingMarker.WALSubdir != "" {
		walSubdir = existingMarker.WALSubdir
	}
	marker := tatrix.StagingBackendMarker{
		SchemaVersion: tatrix.StagingBackendSchemaVerV1,
		Backend:       tatrix.StagingBackendWAL,
		WALSubdir:     walSubdir,
	}
	if err := tatrix.SaveJSON(fileStore.BackendMarkerPath(), marker); err != nil {
		return tatrix.MigrationReport{}, err
	}
	return tatrix.MigrationReport{
		FromBackend: fromBackend,
		ToBackend:   tatrix.StagingBackendWAL,
		Audit:       audit,
	}, nil
}

// ExportToFileMode executes the reversible rollback/migration back to file mode.
func (s *Store) ExportToFileMode(ctx context.Context) (tatrix.MigrationReport, error) {
	if err := s.RequireNoPendingAmbiguousWrite(); err != nil {
		return tatrix.MigrationReport{}, err
	}
	fromBackend, err := s.Backend()
	if err != nil {
		return tatrix.MigrationReport{}, err
	}
	if fromBackend == tatrix.StagingBackendFile {
		audit, err := s.VerifyAllObjects(ctx)
		if err != nil {
			return tatrix.MigrationReport{}, err
		}
		return tatrix.MigrationReport{
			FromBackend: tatrix.StagingBackendFile,
			ToBackend:   tatrix.StagingBackendFile,
			Audit:       audit,
		}, nil
	}

	var (
		latestIdx tatrix.StagingIndex
		walAudit  tatrix.PinAuditReport
	)
	err = s.withCheckpoint(func(ckpt *checkpoint.Store) error {
		if _, err := ckpt.AcquireLease(ctx, checkpoint.LeaseRequest{
			Scope: s.effectiveScope(),
			Owner: "tatrix-export-quiesce",
			TTL:   s.effectiveLeaseTTL(),
		}); err != nil {
			return mapCheckpointError(err)
		}
		loaded, _, found, err := s.loadFencedSnapshot(ctx, ckpt, "")
		if err != nil {
			return err
		}
		if !found {
			return checkpoint.ErrMissing
		}
		audit, err := tatrix.VerifyReferencedPinObjects(s.dir, loaded)
		if err != nil {
			return err
		}
		latestIdx = loaded
		walAudit = audit
		return nil
	})
	if err != nil {
		return tatrix.MigrationReport{}, err
	}

	if err := tatrix.SaveJSON(s.IndexPath(), latestIdx); err != nil {
		return tatrix.MigrationReport{}, err
	}

	fileRaw, err := os.ReadFile(s.IndexPath())
	if err != nil {
		return tatrix.MigrationReport{}, fmt.Errorf("tatrix: verify exported file index: %w", err)
	}
	var fileIdx tatrix.StagingIndex
	if err := json.Unmarshal(fileRaw, &fileIdx); err != nil {
		return tatrix.MigrationReport{}, fmt.Errorf("tatrix: corrupt exported file index: %w", err)
	}
	tatrix.NormalizeStagingIndex(&fileIdx)
	fileAudit, err := tatrix.VerifyReferencedPinObjects(s.dir, fileIdx)
	if err != nil {
		return tatrix.MigrationReport{}, err
	}
	if fileAudit.Version != walAudit.Version ||
		fileAudit.ControlDigest != walAudit.ControlDigest ||
		fileAudit.PinCount != walAudit.PinCount ||
		fileAudit.ActiveCount != walAudit.ActiveCount ||
		fileAudit.IndexDigest != walAudit.IndexDigest {
		return tatrix.MigrationReport{}, fmt.Errorf("tatrix: exported file index verification mismatch (wal=%+v file=%+v)", walAudit, fileAudit)
	}

	marker := tatrix.StagingBackendMarker{
		SchemaVersion: tatrix.StagingBackendSchemaVerV1,
		Backend:       tatrix.StagingBackendFile,
	}
	if err := tatrix.SaveJSON(s.BackendMarkerPath(), marker); err != nil {
		return tatrix.MigrationReport{}, err
	}
	return tatrix.MigrationReport{
		FromBackend: fromBackend,
		ToBackend:   tatrix.StagingBackendFile,
		Audit:       fileAudit,
	}, nil
}

// ExportStagingToFileMode opens baseDir's current staging store and performs a
// verified reversible export to file mode.
func ExportStagingToFileMode(ctx context.Context, baseDir string) (tatrix.MigrationReport, error) {
	return WrapCASStore(tatrix.NewCASStore(baseDir)).ExportToFileMode(ctx)
}

func mapCheckpointError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, checkpoint.ErrVersionConflict):
		return fmt.Errorf("%w: %w", tatrix.ErrCASConflict, err)
	case errors.Is(err, checkpoint.ErrFenced):
		return fmt.Errorf("%w: %w", tatrix.ErrStagingFenced, err)
	case errors.Is(err, checkpoint.ErrExpiredLease):
		return fmt.Errorf("%w: %w", tatrix.ErrStagingLeaseExpired, err)
	case errors.Is(err, checkpoint.ErrInvalidLease):
		return fmt.Errorf("%w: %w", tatrix.ErrStagingInvalidLease, err)
	case errors.Is(err, checkpoint.ErrUncertainCommit):
		return fmt.Errorf("%w: %w", tatrix.ErrStagingUncertainCommit, err)
	default:
		return err
	}
}
