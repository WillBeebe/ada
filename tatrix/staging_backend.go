package tatrix

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/checkpoint"
	"github.com/WillBeebe/pgwire/cas"
	"github.com/WillBeebe/pgwire/cas/wal"
)

// StagingBackend selects where the mutable Tatrix StagingIndex is persisted.
// Immutable candidate pin objects ALWAYS stay content-addressed under <dir>/cas/<pinDigest>.json.
type StagingBackend string

const (
	// StagingBackendAuto reads <dir>/cas/backend.json when present and defaults
	// to StagingBackendFile for full backward compatibility.
	StagingBackendAuto StagingBackend = ""

	// StagingBackendFile stores the mutable index in <dir>/cas/index.json.
	StagingBackendFile StagingBackend = "file"

	// StagingBackendWAL stores the mutable index in a local pgwire/cas/wal store
	// via Mater's fenced checkpoint adapter (<dir>/cas/wal).
	StagingBackendWAL StagingBackend = "wal"

	// StagingBackendInjected stores the mutable index in a host-supplied
	// pgwire/cas.Store via Mater's fenced checkpoint adapter. The host owns
	// opening, configuring, and closing the injected store.
	StagingBackendInjected StagingBackend = "injected"

	stagingBackendMarkerFile  = "backend.json"
	stagingPendingWriteFile   = "pending_ambiguous.json"
	defaultStagingWALSubdir   = "wal"
	defaultStagingLeaseOwner  = "tatrix-staging"
	defaultStagingLeaseTTL    = 30 * time.Second
	stagingBackendSchemaVerV1 = 1
)

var (
	// ErrStagingFenced indicates a stale writer lease was superseded by a newer epoch.
	ErrStagingFenced = errors.New("tatrix: staging index writer fenced by newer epoch")

	// ErrStagingLeaseExpired indicates the writer's staging index lease expired.
	ErrStagingLeaseExpired = errors.New("tatrix: staging index lease expired")

	// ErrStagingInvalidLease indicates a missing or unrecognized staging lease.
	ErrStagingInvalidLease = errors.New("tatrix: invalid staging index lease")

	// ErrStagingUncertainCommit indicates an index CAS timed out or failed ambiguously
	// and read-back could not prove commit. Callers must hold and reconcile; never
	// fall back to a stale file.
	ErrStagingUncertainCommit = errors.New("tatrix: uncertain staging index commit; hold and reconcile")

	// ErrAmbiguousWritePending indicates an unresolved ambiguous index write is
	// held on disk; mutations, orphan sweeps, and file-mode export are refused
	// until ReconcilePendingWrite resolves it.
	ErrAmbiguousWritePending = errors.New("tatrix: pending ambiguous staging index write must be reconciled first")

	// ErrCorruptPinObject indicates a content-addressed <pinDigest>.json object
	// is missing, unreadable, corrupt, or disagrees with its immutable fields.
	ErrCorruptPinObject = errors.New("tatrix: corrupt or missing candidate pin object")

	// ErrUnsupportedBackend indicates an unrecognized or incomplete staging backend configuration.
	ErrUnsupportedBackend = errors.New("tatrix: unsupported staging backend configuration")
)

// CASStoreConfig configures host-selected backend behavior for CASStore.
type CASStoreConfig struct {
	Backend              StagingBackend
	Store                cas.Store        // required for StagingBackendInjected; host owns Close
	WALDir               string           // optional override for WAL directory (default: <dir>/cas/wal)
	Scope                mater.Scope      // optional override (default: DefaultStagingIndexScope())
	Owner                string           // lease owner label (default: "tatrix-staging")
	LeaseTTL             time.Duration    // lease TTL (default: 30s)
	Clock                func() time.Time // optional deterministic clock
	ReconcileTimeout     time.Duration    // optional override for checkpoint auto read-back
	DisableAutoReconcile bool             // if true, passes checkpoint.WithReconcileTimeout(0)
	StrictLease          bool             // if true, commits require an explicit bound lease via AcquireIndexLease/SetIndexLease
	BeforeIndexCommit    func(idx StagingIndex, writtenPin *CandidatePin) error
}

type stagingBackendMarker struct {
	SchemaVersion int            `json:"schema_version"`
	Backend       StagingBackend `json:"backend"`
	WALSubdir     string         `json:"wal_subdir,omitempty"`
}

// pendingAmbiguousWrite stores ONLY non-secret write identity for post-crash
// reconciliation. Lease tokens are NEVER written here.
type pendingAmbiguousWrite struct {
	SchemaVersion   int         `json:"schema_version"`
	Scope           mater.Scope `json:"scope"`
	ExpectedVersion uint64      `json:"expected_version"`
	LogicalRevision uint64      `json:"logical_revision"`
	PayloadDigest   string      `json:"payload_digest"`
	LastOperation   string      `json:"last_operation"`
	Payload         []byte      `json:"payload"`
}

// PinAuditReport captures verified object counts and SHA-256 digests for all
// candidate pin objects referenced by a StagingIndex.
type PinAuditReport struct {
	Version       uint64            `json:"version"`
	ControlDigest string            `json:"control_digest"`
	PinCount      int               `json:"pin_count"`
	ActiveCount   int               `json:"active_count"`
	IndexDigest   string            `json:"index_digest"`
	ObjectDigests map[string]string `json:"object_digests"`
}

// OrphanRecoveryReport summarizes an orphan pin object recovery pass after a
// crash between immutable object write and conditional index publication.
type OrphanRecoveryReport struct {
	Audit              PinAuditReport `json:"audit"`
	OrphanFilesRemoved []string       `json:"orphan_files_removed"`
}

// MigrationReport records a verified transition between file and WAL staging modes.
type MigrationReport struct {
	FromBackend StagingBackend `json:"from_backend"`
	ToBackend   StagingBackend `json:"to_backend"`
	Audit       PinAuditReport `json:"audit"`
}

// DefaultStagingIndexScope returns the canonical Mater scope used for a
// campaign directory's mutable StagingIndex checkpoint.
func DefaultStagingIndexScope() mater.Scope {
	return mater.Scope{
		Tenant:      "local",
		Application: "tatrix-staging",
		Subject:     "staging-index",
		Kind:        mater.Obligation,
	}
}

// NewCASStoreWithConfig creates a CASStore with an explicitly host-selected backend.
// For StagingBackendInjected, the caller retains ownership of opening and closing cfg.Store.
// For StagingBackendWAL, the returned CASStore owns its local WAL handle and callers
// should call Close() when done.
func NewCASStoreWithConfig(baseDir string, cfg CASStoreConfig) (*CASStore, error) {
	if strings.TrimSpace(baseDir) == "" {
		return nil, fmt.Errorf("%w: empty base directory", ErrUnsupportedBackend)
	}
	casDir := filepath.Join(baseDir, "cas")
	if err := os.MkdirAll(casDir, 0700); err != nil {
		return nil, err
	}
	customWALDir := strings.TrimSpace(cfg.WALDir) != ""
	norm := normalizeCASStoreConfig(casDir, cfg)
	switch norm.Backend {
	case StagingBackendAuto, StagingBackendFile:
		return &CASStore{dir: casDir, cfg: norm, hasCfg: true, customWALDir: customWALDir}, nil
	case StagingBackendInjected:
		if norm.Store == nil {
			return nil, fmt.Errorf("%w: StagingBackendInjected requires non-nil cas.Store", ErrUnsupportedBackend)
		}
		ckpt, err := checkpoint.New(norm.Store, buildCheckpointOptions(norm)...)
		if err != nil {
			return nil, err
		}
		return &CASStore{dir: casDir, cfg: norm, hasCfg: true, customWALDir: customWALDir, ckpt: ckpt}, nil
	case StagingBackendWAL:
		var walOpts []wal.Option
		if norm.Clock != nil {
			walOpts = append(walOpts, wal.WithClock(norm.Clock))
		}
		ws, err := wal.OpenCASStore(norm.WALDir, walOpts...)
		if err != nil {
			return nil, fmt.Errorf("tatrix: open staging WAL store: %w", err)
		}
		ckpt, err := checkpoint.New(ws, buildCheckpointOptions(norm)...)
		if err != nil {
			_ = ws.Close()
			return nil, err
		}
		return &CASStore{dir: casDir, cfg: norm, hasCfg: true, customWALDir: customWALDir, ownedWAL: ws, ckpt: ckpt}, nil
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedBackend, norm.Backend)
	}
}

// OpenWALCASStore opens a local pgwire WAL-backed staging store under <baseDir>/cas/wal.
// Callers should defer Close().
func OpenWALCASStore(baseDir string, opts ...func(*CASStoreConfig)) (*CASStore, error) {
	cfg := CASStoreConfig{Backend: StagingBackendWAL}
	for _, fn := range opts {
		if fn != nil {
			fn(&cfg)
		}
	}
	cfg.Backend = StagingBackendWAL
	return NewCASStoreWithConfig(baseDir, cfg)
}

func normalizeCASStoreConfig(casDir string, cfg CASStoreConfig) CASStoreConfig {
	if cfg.WALDir == "" {
		cfg.WALDir = filepath.Join(casDir, defaultStagingWALSubdir)
	}
	if err := cfg.Scope.Validate(); err != nil {
		cfg.Scope = DefaultStagingIndexScope()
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
func (c *CASStore) Close() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	if c.ownedWAL == nil {
		if c.hasCfg && c.cfg.Backend == StagingBackendWAL {
			c.closed = true
		}
		return nil
	}
	err := c.ownedWAL.Close()
	c.ownedWAL = nil
	c.ckpt = nil
	c.closed = true
	return err
}

func (c *CASStore) backendMarkerPath() string {
	return filepath.Join(c.dir, stagingBackendMarkerFile)
}

func (c *CASStore) pendingWritePath() string {
	return filepath.Join(c.dir, stagingPendingWriteFile)
}

func (c *CASStore) readBackendMarker() (stagingBackendMarker, bool, error) {
	b, err := os.ReadFile(c.backendMarkerPath())
	if err != nil {
		if os.IsNotExist(err) {
			return stagingBackendMarker{}, false, nil
		}
		return stagingBackendMarker{}, false, err
	}
	var m stagingBackendMarker
	if err := json.Unmarshal(b, &m); err != nil {
		return stagingBackendMarker{}, false, fmt.Errorf("%w: corrupt backend marker: %v", ErrUnsupportedBackend, err)
	}
	if m.SchemaVersion != stagingBackendSchemaVerV1 {
		return stagingBackendMarker{}, false, fmt.Errorf("%w: unsupported backend marker schema %d", ErrUnsupportedBackend, m.SchemaVersion)
	}
	if m.Backend != StagingBackendFile && m.Backend != StagingBackendWAL {
		return stagingBackendMarker{}, false, fmt.Errorf("%w: unknown backend %q in marker", ErrUnsupportedBackend, m.Backend)
	}
	return m, true, nil
}

// Backend returns the effective staging backend for c.
func (c *CASStore) Backend() (StagingBackend, error) {
	if c == nil {
		return "", fmt.Errorf("%w: nil CASStore", ErrUnsupportedBackend)
	}
	if c.hasCfg && c.cfg.Backend != StagingBackendAuto {
		return c.cfg.Backend, nil
	}
	m, ok, err := c.readBackendMarker()
	if err != nil {
		return "", err
	}
	if !ok {
		return StagingBackendFile, nil
	}
	return m.Backend, nil
}

// effectiveScope returns the Mater scope bound to this CASStore.
func (c *CASStore) effectiveScope() mater.Scope {
	if c.hasCfg && c.cfg.Scope.Validate() == nil {
		return c.cfg.Scope
	}
	return DefaultStagingIndexScope()
}

func (c *CASStore) effectiveOwner() string {
	if c.hasCfg && strings.TrimSpace(c.cfg.Owner) != "" {
		return c.cfg.Owner
	}
	return defaultStagingLeaseOwner
}

func (c *CASStore) effectiveLeaseTTL() time.Duration {
	if c.hasCfg && c.cfg.LeaseTTL > 0 {
		return c.cfg.LeaseTTL
	}
	return defaultStagingLeaseTTL
}

// withCheckpoint runs fn with an active *checkpoint.Store. When c was created
// via NewCASStore(dir) and backend.json selects WAL, it opens a transient WAL
// handle for the call and closes it immediately before returning; when c holds
// an explicit persistent WAL or injected handle, it reuses it without closing.
func (c *CASStore) withCheckpoint(fn func(ckpt *checkpoint.Store) error) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return checkpoint.ErrStoreClosed
	}
	existing := c.ckpt
	customWALDir := c.customWALDir
	cfg := normalizeCASStoreConfig(c.dir, c.cfg)
	c.mu.Unlock()
	if existing != nil {
		return fn(existing)
	}
	marker, ok, err := c.readBackendMarker()
	if err != nil {
		return err
	}
	walDir := cfg.WALDir
	if !customWALDir && ok && marker.WALSubdir != "" {
		walDir = filepath.Join(c.dir, marker.WALSubdir)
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
// store's StagingIndex scope and binds it to c.
func (c *CASStore) AcquireIndexLease(ctx context.Context, owner string, ttl time.Duration) (checkpoint.Lease, error) {
	if strings.TrimSpace(owner) == "" {
		owner = c.effectiveOwner()
	}
	if ttl <= 0 {
		ttl = c.effectiveLeaseTTL()
	}
	var out checkpoint.Lease
	err := c.withCheckpoint(func(ckpt *checkpoint.Store) error {
		l, err := ckpt.AcquireLease(ctx, checkpoint.LeaseRequest{
			Scope: c.effectiveScope(),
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
	c.mu.Lock()
	cp := out
	c.lease = &cp
	c.mu.Unlock()
	return out, nil
}

// SetIndexLease binds an externally acquired (redacted) checkpoint.Lease to c.
func (c *CASStore) SetIndexLease(lease checkpoint.Lease) {
	c.mu.Lock()
	cp := lease
	c.lease = &cp
	c.mu.Unlock()
}

// IndexLease returns the currently bound redacted checkpoint.Lease, if any.
func (c *CASStore) IndexLease() (checkpoint.Lease, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lease == nil {
		return checkpoint.Lease{}, false
	}
	return *c.lease, true
}

func (c *CASStore) leaseForCommit(ctx context.Context, ckpt *checkpoint.Store) (checkpoint.Lease, error) {
	c.mu.Lock()
	bound := c.lease
	strict := c.hasCfg && c.cfg.StrictLease
	c.mu.Unlock()
	if bound != nil {
		return *bound, nil
	}
	if strict {
		return checkpoint.Lease{}, fmt.Errorf("%w: %w: strict lease mode requires AcquireIndexLease before write", ErrStagingInvalidLease, checkpoint.ErrInvalidLease)
	}
	l, err := ckpt.AcquireLease(ctx, checkpoint.LeaseRequest{
		Scope: c.effectiveScope(),
		Owner: c.effectiveOwner(),
		TTL:   c.effectiveLeaseTTL(),
	})
	if err != nil {
		return checkpoint.Lease{}, mapCheckpointError(err)
	}
	return l, nil
}

// HasPendingAmbiguousWrite reports whether an unresolved ambiguous index write
// hold marker exists on disk.
func (c *CASStore) HasPendingAmbiguousWrite() (bool, error) {
	_, err := os.Stat(c.pendingWritePath())
	if err == nil {
		return true, nil
	}
	if os.IsNotExist(err) {
		return false, nil
	}
	return false, err
}

func (c *CASStore) requireNoPendingAmbiguousWrite() error {
	pending, err := c.HasPendingAmbiguousWrite()
	if err != nil {
		return err
	}
	if pending {
		return ErrAmbiguousWritePending
	}
	return nil
}

func (c *CASStore) savePendingAmbiguousWrite(w checkpoint.Write) error {
	rec := pendingAmbiguousWrite{
		SchemaVersion:   stagingBackendSchemaVerV1,
		Scope:           w.Scope,
		ExpectedVersion: w.ExpectedVersion,
		LogicalRevision: w.LogicalRevision,
		PayloadDigest:   w.PayloadDigest,
		LastOperation:   w.LastOperation,
		Payload:         append([]byte(nil), w.Payload...),
	}
	return save(c.pendingWritePath(), rec)
}

func (c *CASStore) loadPendingAmbiguousWrite() (checkpoint.Write, error) {
	b, err := os.ReadFile(c.pendingWritePath())
	if err != nil {
		return checkpoint.Write{}, err
	}
	var rec pendingAmbiguousWrite
	if err := json.Unmarshal(b, &rec); err != nil {
		return checkpoint.Write{}, fmt.Errorf("tatrix: corrupt pending ambiguous write marker: %w", err)
	}
	if rec.SchemaVersion != stagingBackendSchemaVerV1 {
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

func (c *CASStore) clearPendingAmbiguousWrite() error {
	if err := os.Remove(c.pendingWritePath()); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// ReconcilePendingWrite resolves a held ambiguous index write via read-back
// against Mater's fenced checkpoint store. If read-back confirms the exact
// operation and payload digest landed, it verifies referenced pin objects,
// clears the hold marker, and returns the confirmed StagingIndex. Otherwise it
// keeps the hold marker intact and returns ErrStagingUncertainCommit (never
// falling back to a stale file).
func (c *CASStore) ReconcilePendingWrite(ctx context.Context) (StagingIndex, checkpoint.CommitResult, error) {
	w, err := c.loadPendingAmbiguousWrite()
	if err != nil {
		return StagingIndex{}, checkpoint.CommitResult{}, err
	}
	var (
		idx StagingIndex
		res checkpoint.CommitResult
	)
	err = c.withCheckpoint(func(ckpt *checkpoint.Store) error {
		r, rErr := ckpt.Reconcile(ctx, w)
		res = r
		if rErr != nil {
			return mapCheckpointError(rErr)
		}
		decoded, dErr := decodeStagingIndexPayload(r.Snapshot.Record.Payload)
		if dErr != nil {
			return dErr
		}
		if _, vErr := verifyReferencedPinObjects(c.dir, decoded); vErr != nil {
			return vErr
		}
		idx = decoded
		return nil
	})
	if err != nil {
		return StagingIndex{}, res, err
	}
	if err := c.clearPendingAmbiguousWrite(); err != nil {
		return StagingIndex{}, res, err
	}
	return idx, res, nil
}

// FenceAndResolvePendingWrite resolves an unresolved ambiguous write by first
// acquiring a new exclusive fencing lease (fencing out any delayed in-flight
// write from the interrupted epoch), then checking read-back via Reconcile.
// If read-back proves the write already landed, it clears the hold and returns
// OutcomeReconciled. If the store is still cleanly at w.ExpectedVersion (or
// missing for w.ExpectedVersion == 0), it verifies all referenced immutable pin
// objects on disk, commits w under the new fencing lease, clears the hold, and
// returns OutcomeApplied. Otherwise it preserves the hold and returns an error.
func (c *CASStore) FenceAndResolvePendingWrite(ctx context.Context) (StagingIndex, checkpoint.CommitResult, error) {
	w, err := c.loadPendingAmbiguousWrite()
	if err != nil {
		return StagingIndex{}, checkpoint.CommitResult{}, err
	}
	var (
		idx StagingIndex
		res checkpoint.CommitResult
	)
	err = c.withCheckpoint(func(ckpt *checkpoint.Store) error {
		lease, lErr := ckpt.AcquireLease(ctx, checkpoint.LeaseRequest{
			Scope: w.Scope,
			Owner: "tatrix-reconcile-fence",
			TTL:   c.effectiveLeaseTTL(),
		})
		if lErr != nil {
			return mapCheckpointError(lErr)
		}
		// Check whether the interrupted write already committed before our fence.
		r, rErr := ckpt.Reconcile(ctx, w)
		if rErr == nil {
			decoded, dErr := decodeStagingIndexPayload(r.Snapshot.Record.Payload)
			if dErr != nil {
				return dErr
			}
			if _, vErr := verifyReferencedPinObjects(c.dir, decoded); vErr != nil {
				return vErr
			}
			res = r
			idx = decoded
			return nil
		}
		// Only retry if the store is still at the exact pre-write expected version.
		canRetry := (w.ExpectedVersion == 0 && r.ObservedMissing) ||
			(r.Observed != nil && r.Observed.Version == w.ExpectedVersion)
		if !canRetry {
			res = r
			return mapCheckpointError(rErr)
		}
		candidateIdx, dErr := decodeStagingIndexPayload(w.Payload)
		if dErr != nil {
			return dErr
		}
		if _, vErr := verifyReferencedPinObjects(c.dir, candidateIdx); vErr != nil {
			return vErr
		}
		cr, cErr := ckpt.Commit(ctx, lease, w)
		res = cr
		if cErr != nil {
			return mapCheckpointError(cErr)
		}
		confirmed, dErr := decodeStagingIndexPayload(cr.Snapshot.Record.Payload)
		if dErr != nil {
			return dErr
		}
		idx = confirmed
		return nil
	})
	if err != nil {
		return StagingIndex{}, res, err
	}
	if err := c.clearPendingAmbiguousWrite(); err != nil {
		return StagingIndex{}, res, err
	}
	return idx, res, nil
}

func encodeStagingIndexPayload(idx StagingIndex) ([]byte, string, error) {
	normalizeStagingIndex(&idx)
	raw, err := json.Marshal(idx)
	if err != nil {
		return nil, "", fmt.Errorf("tatrix: marshal staging index: %w", err)
	}
	return raw, checkpoint.DigestPayload(raw), nil
}

func decodeStagingIndexPayload(raw []byte) (StagingIndex, error) {
	var idx StagingIndex
	if err := json.Unmarshal(raw, &idx); err != nil {
		return StagingIndex{}, fmt.Errorf("tatrix: corrupt fenced staging index payload: %w", err)
	}
	normalizeStagingIndex(&idx)
	return idx, nil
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

func (c *CASStore) loadFencedSnapshot(ctx context.Context, ckpt *checkpoint.Store, controlDigest string) (StagingIndex, checkpoint.Snapshot, bool, error) {
	snap, err := ckpt.Load(ctx, c.effectiveScope())
	if err != nil {
		if errors.Is(err, checkpoint.ErrMissing) {
			return StagingIndex{}, checkpoint.Snapshot{}, false, nil
		}
		return StagingIndex{}, checkpoint.Snapshot{}, false, mapCheckpointError(err)
	}
	idx, err := decodeStagingIndexPayload(snap.Record.Payload)
	if err != nil {
		return StagingIndex{}, checkpoint.Snapshot{}, false, err
	}
	if idx.ControlDigest != "" && controlDigest != "" && idx.ControlDigest != controlDigest {
		return StagingIndex{}, checkpoint.Snapshot{}, false, fmt.Errorf("tatrix: frozen control digest mutated: %s != %s", controlDigest, idx.ControlDigest)
	}
	return idx, snap, true, nil
}

func (c *CASStore) commitFencedIndex(
	ctx context.Context,
	ckpt *checkpoint.Store,
	action string,
	expectedCASVer uint64,
	nextIdx StagingIndex,
	writtenPin *CandidatePin,
) (StagingIndex, checkpoint.CommitResult, error) {
	if c.hasCfg && c.cfg.BeforeIndexCommit != nil {
		if err := c.cfg.BeforeIndexCommit(nextIdx, writtenPin); err != nil {
			return StagingIndex{}, checkpoint.CommitResult{}, err
		}
	}
	raw, digest, err := encodeStagingIndexPayload(nextIdx)
	if err != nil {
		return StagingIndex{}, checkpoint.CommitResult{}, err
	}
	lease, err := c.leaseForCommit(ctx, ckpt)
	if err != nil {
		return StagingIndex{}, checkpoint.CommitResult{}, err
	}
	scope := c.effectiveScope()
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
			// Hold durably so no caller can silently fall back to a stale file.
			if saveErr := c.savePendingAmbiguousWrite(w); saveErr != nil {
				return StagingIndex{}, res, errors.Join(mapCheckpointError(err), fmt.Errorf("tatrix: persist pending ambiguous write hold: %w", saveErr))
			}
		}
		return StagingIndex{}, res, mapCheckpointError(err)
	}
	confirmed, err := decodeStagingIndexPayload(res.Snapshot.Record.Payload)
	if err != nil {
		return StagingIndex{}, res, err
	}
	return confirmed, res, nil
}

func (c *CASStore) loadOrInitFenced(ctx context.Context, controlDigest string) (StagingIndex, checkpoint.Snapshot, error) {
	var (
		outIdx  StagingIndex
		outSnap checkpoint.Snapshot
	)
	err := c.withCheckpoint(func(ckpt *checkpoint.Store) error {
		idx, snap, found, err := c.loadFencedSnapshot(ctx, ckpt, controlDigest)
		if err != nil {
			return err
		}
		if found {
			outIdx = idx
			outSnap = snap
			return nil
		}
		if err := c.requireNoPendingAmbiguousWrite(); err != nil {
			return err
		}
		initIdx, ctrlPin := newControlBaseline(controlDigest)
		// Write and verify immutable control pin object BEFORE publishing the index.
		if _, err := writeAndVerifyPinObject(c.dir, ctrlPin); err != nil {
			return err
		}
		confirmed, res, err := c.commitFencedIndex(ctx, ckpt, "init", 0, initIdx, &ctrlPin)
		if err != nil {
			// If a concurrent writer initialized the exact same baseline, reload and verify controlDigest.
			if errors.Is(err, ErrCASConflict) {
				idx2, snap2, found2, err2 := c.loadFencedSnapshot(ctx, ckpt, controlDigest)
				if err2 == nil && found2 {
					outIdx = idx2
					outSnap = snap2
					return nil
				}
			}
			return err
		}
		outIdx = confirmed
		outSnap = res.Snapshot
		return nil
	})
	return outIdx, outSnap, err
}

func (c *CASStore) pinCandidateWithPatchFenced(
	ctx context.Context,
	expectedVersion uint64,
	n Node,
	parentPinDigest string,
	candidateName string,
	patchDigest string,
	combinedFromPins []string,
) (StagingIndex, CandidatePin, error) {
	if err := os.MkdirAll(c.dir, 0700); err != nil {
		return StagingIndex{}, CandidatePin{}, err
	}
	if err := c.requireNoPendingAmbiguousWrite(); err != nil {
		return StagingIndex{}, CandidatePin{}, err
	}
	var (
		outIdx StagingIndex
		outPin CandidatePin
	)
	err := c.withCheckpoint(func(ckpt *checkpoint.Store) error {
		idx, snap, err := c.loadOrInitInCheckpoint(ctx, ckpt, "")
		if err != nil {
			return err
		}
		nextIdx, pin, mutated, err := preparePinTransition(idx, expectedVersion, n, parentPinDigest, candidateName, patchDigest, combinedFromPins)
		if err != nil {
			return err
		}
		if !mutated {
			if _, err := verifyPinObjectOnDisk(c.dir, pin); err != nil {
				return err
			}
			outIdx = nextIdx
			outPin = pin
			return nil
		}
		// Write and verify immutable candidate pin object BEFORE conditional index CAS.
		if _, err := writeAndVerifyPinObject(c.dir, pin); err != nil {
			return err
		}
		confirmed, _, err := c.commitFencedIndex(ctx, ckpt, "pin:"+pin.PinDigest, snap.Version, nextIdx, &pin)
		if err != nil {
			return err
		}
		outIdx = confirmed
		outPin = pin
		return nil
	})
	return outIdx, outPin, err
}

func (c *CASStore) adoptFenced(ctx context.Context, expectedVersion uint64, pinDigest string) (StagingIndex, CandidatePin, error) {
	if err := os.MkdirAll(c.dir, 0700); err != nil {
		return StagingIndex{}, CandidatePin{}, err
	}
	if err := c.requireNoPendingAmbiguousWrite(); err != nil {
		return StagingIndex{}, CandidatePin{}, err
	}
	var (
		outIdx StagingIndex
		outPin CandidatePin
	)
	err := c.withCheckpoint(func(ckpt *checkpoint.Store) error {
		idx, snap, err := c.loadOrInitInCheckpoint(ctx, ckpt, "")
		if err != nil {
			return err
		}
		nextIdx, pin, superseded, err := prepareAdoptTransition(idx, expectedVersion, pinDigest)
		if err != nil {
			return err
		}
		// Verify immutable candidate pin object integrity on disk BEFORE conditional index CAS.
		// Never overwrite immutable pin files in place before CAS wins.
		if _, err := verifyPinObjectOnDisk(c.dir, pin); err != nil {
			return err
		}
		for _, sp := range superseded {
			if _, err := verifyPinObjectOnDisk(c.dir, sp); err != nil {
				return err
			}
		}
		confirmed, _, err := c.commitFencedIndex(ctx, ckpt, "adopt:"+pinDigest, snap.Version, nextIdx, nil)
		if err != nil {
			return err
		}
		outIdx = confirmed
		outPin = pin
		return nil
	})
	return outIdx, outPin, err
}

func (c *CASStore) rollbackFenced(
	ctx context.Context,
	expectedVersion uint64,
	targetPinOrNode string,
	reason string,
	parentEdgesByNode map[string][]string,
) (StagingIndex, CandidatePin, []string, error) {
	if err := os.MkdirAll(c.dir, 0700); err != nil {
		return StagingIndex{}, CandidatePin{}, nil, err
	}
	if err := c.requireNoPendingAmbiguousWrite(); err != nil {
		return StagingIndex{}, CandidatePin{}, nil, err
	}
	var (
		outIdx   StagingIndex
		outPin   CandidatePin
		outStale []string
	)
	err := c.withCheckpoint(func(ckpt *checkpoint.Store) error {
		idx, snap, err := c.loadOrInitInCheckpoint(ctx, ckpt, "")
		if err != nil {
			return err
		}
		nextIdx, target, staleList, _, err := prepareRollbackTransition(idx, expectedVersion, targetPinOrNode, reason, parentEdgesByNode)
		if err != nil {
			return err
		}
		// Verify target and all active/restored immutable pin objects before publishing rollback index.
		if _, err := verifyPinObjectOnDisk(c.dir, target); err != nil {
			return err
		}
		for _, ap := range nextIdx.ActivePins {
			if p, ok := nextIdx.Pins[ap]; ok {
				if _, err := verifyPinObjectOnDisk(c.dir, p); err != nil {
					return err
				}
			}
		}
		confirmed, _, err := c.commitFencedIndex(ctx, ckpt, "rollback:"+target.PinDigest, snap.Version, nextIdx, nil)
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

func (c *CASStore) loadOrInitInCheckpoint(ctx context.Context, ckpt *checkpoint.Store, controlDigest string) (StagingIndex, checkpoint.Snapshot, error) {
	idx, snap, found, err := c.loadFencedSnapshot(ctx, ckpt, controlDigest)
	if err != nil {
		return StagingIndex{}, checkpoint.Snapshot{}, err
	}
	if found {
		return idx, snap, nil
	}
	initIdx, ctrlPin := newControlBaseline(controlDigest)
	if _, err := writeAndVerifyPinObject(c.dir, ctrlPin); err != nil {
		return StagingIndex{}, checkpoint.Snapshot{}, err
	}
	confirmed, res, err := c.commitFencedIndex(ctx, ckpt, "init", 0, initIdx, &ctrlPin)
	if err != nil {
		if errors.Is(err, ErrCASConflict) {
			idx2, snap2, found2, err2 := c.loadFencedSnapshot(ctx, ckpt, controlDigest)
			if err2 == nil && found2 {
				return idx2, snap2, nil
			}
		}
		return StagingIndex{}, checkpoint.Snapshot{}, err
	}
	return confirmed, res.Snapshot, nil
}

// VerifyAllObjects verifies the authoritative StagingIndex and every referenced
// immutable <pinDigest>.json object on disk.
func (c *CASStore) VerifyAllObjects(ctx context.Context) (PinAuditReport, error) {
	if err := c.requireNoPendingAmbiguousWrite(); err != nil {
		return PinAuditReport{}, err
	}
	backend, err := c.Backend()
	if err != nil {
		return PinAuditReport{}, err
	}
	var idx StagingIndex
	if backend == StagingBackendFile {
		b, err := os.ReadFile(c.indexPath())
		if err != nil {
			return PinAuditReport{}, err
		}
		if err := json.Unmarshal(b, &idx); err != nil {
			return PinAuditReport{}, fmt.Errorf("tatrix: corrupt cas index: %w", err)
		}
		normalizeStagingIndex(&idx)
	} else {
		err := c.withCheckpoint(func(ckpt *checkpoint.Store) error {
			loaded, _, found, err := c.loadFencedSnapshot(ctx, ckpt, "")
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
			return PinAuditReport{}, err
		}
	}
	return verifyReferencedPinObjects(c.dir, idx)
}

// RecoverOrphanObjects safely verifies all pin objects referenced by the
// authoritative StagingIndex and removes unreferenced orphan <pinDigest>.json
// files left behind by a crash between object write and conditional index CAS.
// Refuses to sweep while an unresolved ambiguous write hold is active.
func (c *CASStore) RecoverOrphanObjects(ctx context.Context) (OrphanRecoveryReport, error) {
	if err := c.requireNoPendingAmbiguousWrite(); err != nil {
		return OrphanRecoveryReport{}, err
	}
	audit, err := c.VerifyAllObjects(ctx)
	if err != nil {
		return OrphanRecoveryReport{}, err
	}
	entries, err := os.ReadDir(c.dir)
	if err != nil {
		return OrphanRecoveryReport{}, err
	}
	var removed []string
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		name := ent.Name()
		if !strings.HasSuffix(name, ".json") {
			continue
		}
		if name == "index.json" || name == stagingBackendMarkerFile || name == stagingPendingWriteFile {
			continue
		}
		stem := strings.TrimSuffix(name, ".json")
		if _, referenced := audit.ObjectDigests[stem]; referenced {
			continue
		}
		if err := os.Remove(filepath.Join(c.dir, name)); err != nil && !os.IsNotExist(err) {
			return OrphanRecoveryReport{}, fmt.Errorf("tatrix: remove orphan pin object %s: %w", name, err)
		}
		removed = append(removed, name)
	}
	slices.Sort(removed)
	return OrphanRecoveryReport{
		Audit:              audit,
		OrphanFilesRemoved: removed,
	}, nil
}

// EnableWALStagingBackend migrates a campaign directory's mutable staging index
// (if an existing file-mode index.json is present) into the local WAL backend
// and switches <dir>/cas/backend.json to "wal".
func EnableWALStagingBackend(ctx context.Context, baseDir string) (MigrationReport, error) {
	casDir := filepath.Join(baseDir, "cas")
	if err := os.MkdirAll(casDir, 0700); err != nil {
		return MigrationReport{}, err
	}
	fileStore := &CASStore{dir: casDir, cfg: normalizeCASStoreConfig(casDir, CASStoreConfig{Backend: StagingBackendFile}), hasCfg: true}
	if err := fileStore.requireNoPendingAmbiguousWrite(); err != nil {
		return MigrationReport{}, err
	}
	existingMarker, hasMarker, err := fileStore.readBackendMarker()
	if err != nil {
		return MigrationReport{}, err
	}
	fromBackend := StagingBackendFile
	if hasMarker {
		fromBackend = existingMarker.Backend
	}

	var audit PinAuditReport
	b, readErr := os.ReadFile(fileStore.indexPath())
	switch {
	case readErr == nil:
		var idx StagingIndex
		if err := json.Unmarshal(b, &idx); err != nil {
			return MigrationReport{}, fmt.Errorf("tatrix: corrupt file staging index before WAL migration: %w", err)
		}
		normalizeStagingIndex(&idx)
		a, err := verifyReferencedPinObjects(casDir, idx)
		if err != nil {
			return MigrationReport{}, err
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
			return MigrationReport{}, err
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
					return fmt.Errorf("%w: WAL staging index v%d is newer than file index v%d", ErrCASConflict, existingIdx.Version, idx.Version)
				}
				if existingIdx.Version == idx.Version {
					if existingSnap.Record.PayloadDigest == audit.IndexDigest {
						rbAudit, err := verifyReferencedPinObjects(casDir, existingIdx)
						if err != nil {
							return err
						}
						audit = rbAudit
						return nil
					}
					return fmt.Errorf("%w: divergent WAL vs file staging index at v%d", ErrCASConflict, idx.Version)
				}
				expectedCASVer = existingSnap.Version
			}
			confirmed, _, err := walStore.commitFencedIndex(ctx, ckpt, "migrate-to-wal", expectedCASVer, idx, nil)
			if err != nil {
				return err
			}
			// Read-back verification in WAL mode before switching marker.
			readBack, _, foundRB, err := walStore.loadFencedSnapshot(ctx, ckpt, idx.ControlDigest)
			if err != nil || !foundRB {
				return fmt.Errorf("tatrix: WAL migration read-back failed: found=%v err=%v", foundRB, err)
			}
			rbAudit, err := verifyReferencedPinObjects(casDir, readBack)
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
			return MigrationReport{}, err
		}
	case os.IsNotExist(readErr):
		if fromBackend == StagingBackendWAL {
			walOpts := []func(*CASStoreConfig){}
			if existingMarker.WALSubdir != "" {
				walOpts = append(walOpts, func(cfg *CASStoreConfig) {
					cfg.WALDir = filepath.Join(casDir, existingMarker.WALSubdir)
				})
			}
			walStore, err := OpenWALCASStore(baseDir, walOpts...)
			if err != nil {
				return MigrationReport{}, err
			}
			defer func() { _ = walStore.Close() }()
			a, vErr := walStore.VerifyAllObjects(ctx)
			if vErr != nil && !errors.Is(vErr, checkpoint.ErrMissing) {
				return MigrationReport{}, vErr
			}
			if vErr == nil {
				audit = a
			}
			return MigrationReport{
				FromBackend: StagingBackendWAL,
				ToBackend:   StagingBackendWAL,
				Audit:       audit,
			}, nil
		}
		// Fresh directory: initialize WAL directory cleanly.
		walStore, err := OpenWALCASStore(baseDir)
		if err != nil {
			return MigrationReport{}, err
		}
		if err := walStore.Close(); err != nil {
			return MigrationReport{}, err
		}
	default:
		return MigrationReport{}, readErr
	}

	walSubdir := defaultStagingWALSubdir
	if hasMarker && existingMarker.WALSubdir != "" {
		walSubdir = existingMarker.WALSubdir
	}
	marker := stagingBackendMarker{
		SchemaVersion: stagingBackendSchemaVerV1,
		Backend:       StagingBackendWAL,
		WALSubdir:     walSubdir,
	}
	if err := save(fileStore.backendMarkerPath(), marker); err != nil {
		return MigrationReport{}, err
	}
	return MigrationReport{
		FromBackend: fromBackend,
		ToBackend:   StagingBackendWAL,
		Audit:       audit,
	}, nil
}

// ExportToFileMode executes the reversible rollback/migration back to file mode:
//  1. Refuses immediately if any unresolved ambiguous write is held.
//  2. Quiesces by acquiring a fresh exclusive fencing lease (fencing prior WAL writers).
//  3. Loads the latest verified StagingIndex from Mater's checkpoint store.
//  4. Verifies every referenced immutable pin object on disk (counts & digests).
//  5. Atomically writes <dir>/cas/index.json and verifies read-back counts/digests in file mode.
//  6. Switches <dir>/cas/backend.json once to "file".
func (c *CASStore) ExportToFileMode(ctx context.Context) (MigrationReport, error) {
	if err := c.requireNoPendingAmbiguousWrite(); err != nil {
		return MigrationReport{}, err
	}
	fromBackend, err := c.Backend()
	if err != nil {
		return MigrationReport{}, err
	}
	if fromBackend == StagingBackendFile {
		audit, err := c.VerifyAllObjects(ctx)
		if err != nil {
			return MigrationReport{}, err
		}
		return MigrationReport{
			FromBackend: StagingBackendFile,
			ToBackend:   StagingBackendFile,
			Audit:       audit,
		}, nil
	}

	var (
		latestIdx StagingIndex
		walAudit  PinAuditReport
	)
	err = c.withCheckpoint(func(ckpt *checkpoint.Store) error {
		// Quiesce: acquire a fresh exclusive epoch fencing out any stale concurrent writers.
		if _, err := ckpt.AcquireLease(ctx, checkpoint.LeaseRequest{
			Scope: c.effectiveScope(),
			Owner: "tatrix-export-quiesce",
			TTL:   c.effectiveLeaseTTL(),
		}); err != nil {
			return mapCheckpointError(err)
		}
		loaded, _, found, err := c.loadFencedSnapshot(ctx, ckpt, "")
		if err != nil {
			return err
		}
		if !found {
			return checkpoint.ErrMissing
		}
		audit, err := verifyReferencedPinObjects(c.dir, loaded)
		if err != nil {
			return err
		}
		latestIdx = loaded
		walAudit = audit
		return nil
	})
	if err != nil {
		return MigrationReport{}, err
	}

	// Atomically write <dir>/cas/index.json (fsync + dir sync).
	if err := save(c.indexPath(), latestIdx); err != nil {
		return MigrationReport{}, err
	}

	// Read back in file mode and verify exact counts and digests BEFORE switching once.
	fileRaw, err := os.ReadFile(c.indexPath())
	if err != nil {
		return MigrationReport{}, fmt.Errorf("tatrix: verify exported file index: %w", err)
	}
	var fileIdx StagingIndex
	if err := json.Unmarshal(fileRaw, &fileIdx); err != nil {
		return MigrationReport{}, fmt.Errorf("tatrix: corrupt exported file index: %w", err)
	}
	normalizeStagingIndex(&fileIdx)
	fileAudit, err := verifyReferencedPinObjects(c.dir, fileIdx)
	if err != nil {
		return MigrationReport{}, err
	}
	if fileAudit.Version != walAudit.Version ||
		fileAudit.ControlDigest != walAudit.ControlDigest ||
		fileAudit.PinCount != walAudit.PinCount ||
		fileAudit.ActiveCount != walAudit.ActiveCount ||
		fileAudit.IndexDigest != walAudit.IndexDigest {
		return MigrationReport{}, fmt.Errorf("tatrix: exported file index verification mismatch (wal=%+v file=%+v)", walAudit, fileAudit)
	}

	// Switch once to file mode via atomic rename + dir sync.
	marker := stagingBackendMarker{
		SchemaVersion: stagingBackendSchemaVerV1,
		Backend:       StagingBackendFile,
	}
	if err := save(c.backendMarkerPath(), marker); err != nil {
		return MigrationReport{}, err
	}
	return MigrationReport{
		FromBackend: fromBackend,
		ToBackend:   StagingBackendFile,
		Audit:       fileAudit,
	}, nil
}

// ExportStagingToFileMode opens baseDir's current staging store and performs a
// verified reversible export to file mode.
func ExportStagingToFileMode(ctx context.Context, baseDir string) (MigrationReport, error) {
	st := NewCASStore(baseDir)
	return st.ExportToFileMode(ctx)
}

func writeAndVerifyPinObject(casDir string, pin CandidatePin) (string, error) {
	if err := validatePinImmutableDigest(pin); err != nil {
		return "", err
	}
	path := filepath.Join(casDir, pin.PinDigest+".json")
	if _, err := os.Stat(path); err == nil {
		// Immutable object already exists on disk: verify it matches rather than rewriting.
		return verifyPinObjectOnDisk(casDir, pin)
	} else if !os.IsNotExist(err) {
		return "", err
	}
	if err := save(path, pin); err != nil {
		return "", err
	}
	return verifyPinObjectOnDisk(casDir, pin)
}

func verifyPinObjectOnDisk(casDir string, expected CandidatePin) (string, error) {
	if err := validatePinImmutableDigest(expected); err != nil {
		return "", err
	}
	path := filepath.Join(casDir, expected.PinDigest+".json")
	b, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("%w: read %s: %v", ErrCorruptPinObject, expected.PinDigest, err)
	}
	var got CandidatePin
	if err := json.Unmarshal(b, &got); err != nil {
		return "", fmt.Errorf("%w: decode %s: %v", ErrCorruptPinObject, expected.PinDigest, err)
	}
	if err := validatePinImmutableDigest(got); err != nil {
		return "", err
	}
	if !pinImmutableFieldsEqual(got, expected) {
		return "", fmt.Errorf("%w: immutable pin object %s disagrees with index record", ErrCorruptPinObject, expected.PinDigest)
	}
	return checkpoint.DigestPayload(b), nil
}

func validatePinImmutableDigest(pin CandidatePin) error {
	if pin.PinDigest == "" {
		return fmt.Errorf("%w: empty pin_digest", ErrCorruptPinObject)
	}
	want := computePinDigestWithPatch(pin.NodeID, pin.ControlDigest, pin.ParentPinDigest, pin.PatchDigest, pin.Features, pin.CombinedFromPins)
	if pin.PinDigest != want {
		return fmt.Errorf("%w: pin_digest %s does not match content hash %s", ErrCorruptPinObject, pin.PinDigest, want)
	}
	return nil
}

func pinImmutableFieldsEqual(a, b CandidatePin) bool {
	af := append([]string(nil), a.Features...)
	bf := append([]string(nil), b.Features...)
	slices.Sort(af)
	slices.Sort(bf)
	ac := append([]string(nil), a.CombinedFromPins...)
	bc := append([]string(nil), b.CombinedFromPins...)
	slices.Sort(ac)
	slices.Sort(bc)
	return a.PinDigest == b.PinDigest &&
		a.ControlDigest == b.ControlDigest &&
		a.NodeID == b.NodeID &&
		a.Candidate == b.Candidate &&
		a.PatchDigest == b.PatchDigest &&
		a.ParentPinDigest == b.ParentPinDigest &&
		a.RollbackPin == b.RollbackPin &&
		a.OverlapGroup == b.OverlapGroup &&
		slices.Equal(af, bf) &&
		slices.Equal(ac, bc)
}

func verifyReferencedPinObjects(casDir string, idx StagingIndex) (PinAuditReport, error) {
	normalizeStagingIndex(&idx)
	if idx.ControlPin == "" {
		return PinAuditReport{}, fmt.Errorf("%w: empty control_pin in staging index", ErrCorruptPinObject)
	}
	if _, ok := idx.Pins[idx.ControlPin]; !ok {
		return PinAuditReport{}, fmt.Errorf("%w: control_pin %s missing from index pins", ErrCorruptPinObject, idx.ControlPin)
	}
	for _, ap := range idx.ActivePins {
		if _, ok := idx.Pins[ap]; !ok {
			return PinAuditReport{}, fmt.Errorf("%w: active pin %s missing from index pins", ErrCorruptPinObject, ap)
		}
	}
	_, idxDigest, err := encodeStagingIndexPayload(idx)
	if err != nil {
		return PinAuditReport{}, err
	}
	digests := make(map[string]string, len(idx.Pins))
	for d, pin := range idx.Pins {
		if pin.PinDigest != d {
			return PinAuditReport{}, fmt.Errorf("%w: index pin key %s != pin_digest %s", ErrCorruptPinObject, d, pin.PinDigest)
		}
		fileDigest, err := verifyPinObjectOnDisk(casDir, pin)
		if err != nil {
			return PinAuditReport{}, err
		}
		digests[d] = fileDigest
	}
	return PinAuditReport{
		Version:       idx.Version,
		ControlDigest: idx.ControlDigest,
		PinCount:      len(idx.Pins),
		ActiveCount:   len(idx.ActivePins),
		IndexDigest:   idxDigest,
		ObjectDigests: digests,
	}, nil
}

func mapCheckpointError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, checkpoint.ErrVersionConflict):
		return fmt.Errorf("%w: %w", ErrCASConflict, err)
	case errors.Is(err, checkpoint.ErrFenced):
		return fmt.Errorf("%w: %w", ErrStagingFenced, err)
	case errors.Is(err, checkpoint.ErrExpiredLease):
		return fmt.Errorf("%w: %w", ErrStagingLeaseExpired, err)
	case errors.Is(err, checkpoint.ErrInvalidLease):
		return fmt.Errorf("%w: %w", ErrStagingInvalidLease, err)
	case errors.Is(err, checkpoint.ErrUncertainCommit):
		return fmt.Errorf("%w: %w", ErrStagingUncertainCommit, err)
	default:
		return err
	}
}
