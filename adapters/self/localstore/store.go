package localstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/mater/durable"
)

// Store is a concurrency-safe, single-host disk or in-memory persistence adapter
// implementing self.ObjectStore, self.HeadStore, and self.SubjectCoordinator
// together with durable publication intents, revocations, tombstones, reader
// leases, mark-and-sweep GC, and durability quarantine.
type Store struct {
	root             string
	inMemory         bool
	clock            func() time.Time
	durableFS        durable.FS
	lockHandle       io.Closer
	retention        *RetentionPolicy
	requireRetention bool

	mu             sync.Mutex
	closed         bool
	faultHook      FaultHook
	memPhaseFaults map[durable.Phase][]phaseFaultRule

	objects          map[self.Digest][]byte
	heads            map[string]self.HeadValue
	generations      map[string]map[string]self.Generation
	localSourceIndex map[string]map[string]bool
	intents          map[string]map[string]PublicationIntent
	publications     map[string][]PublicationRecord
	quarantine       QuarantineState
	revocations      []RevocationRecord
	revWatermark     uint64
	tombstones       []Tombstone
	leases           map[string]map[string]ReaderLease
	fences           map[string]subjectFenceRecord
}

var (
	_ self.ObjectStore        = (*Store)(nil)
	_ self.HeadStore          = (*Store)(nil)
	_ self.SubjectCoordinator = (*Store)(nil)
)

// NewMemory creates an isolated in-memory Store with identical semantics,
// validation, quarantine, and fault hooks as the on-disk store.
func NewMemory(opts ...Option) (*Store, error) {
	cfg := applyOptions(opts)
	now := cfg.clock().UTC()
	return &Store{
		inMemory:         true,
		clock:            cfg.clock,
		durableFS:        cfg.durableFS,
		retention:        cfg.retention,
		requireRetention: cfg.requireRetention,
		faultHook:        cfg.faultHook,
		memPhaseFaults:   make(map[durable.Phase][]phaseFaultRule),
		objects:          make(map[self.Digest][]byte),
		heads:            make(map[string]self.HeadValue),
		generations:      make(map[string]map[string]self.Generation),
		localSourceIndex: make(map[string]map[string]bool),
		intents:          make(map[string]map[string]PublicationIntent),
		publications:     make(map[string][]PublicationRecord),
		quarantine:       QuarantineState{Schema: self.SchemaVersion, Entries: []QuarantineEntry{}, UpdatedAt: now},
		revocations:      []RevocationRecord{},
		tombstones:       []Tombstone{},
		leases:           make(map[string]map[string]ReaderLease),
		fences:           make(map[string]subjectFenceRecord),
	}, nil
}

// Open opens or initializes a crash-safe single-host disk Store under dir.
// It rejects symlinks, acquires an exclusive non-blocking OS lock (failing
// closed on contention or unsupported platforms), sweeps orphaned staging files,
// replays any pending revocation WAL, verifies SHA-256 integrity of stored
// objects and active generations, and enters quarantine on detected corruption.
func Open(dir string, opts ...Option) (*Store, error) {
	if strings.TrimSpace(dir) == "" || strings.ContainsRune(dir, '\x00') {
		return nil, invalidErr("store directory must not be empty")
	}
	absRoot, err := filepath.Abs(filepath.Clean(dir))
	if err != nil {
		return nil, invalidErr("resolve store directory", err)
	}
	if err := ensureSafeDir(absRoot, absRoot); err != nil {
		return nil, err
	}

	cfg := applyOptions(opts)
	locker := cfg.locker
	if cfg.simulateLockUnsupport {
		locker = unsupportedLocker{}
	} else if locker == nil {
		locker = osLocker{}
	}
	lh, err := locker.Lock(absRoot)
	if err != nil {
		return nil, err
	}

	now := cfg.clock().UTC()
	s := &Store{
		root:             absRoot,
		inMemory:         false,
		clock:            cfg.clock,
		durableFS:        cfg.durableFS,
		lockHandle:       lh,
		retention:        cfg.retention,
		requireRetention: cfg.requireRetention,
		faultHook:        cfg.faultHook,
		memPhaseFaults:   make(map[durable.Phase][]phaseFaultRule),
		objects:          make(map[self.Digest][]byte),
		heads:            make(map[string]self.HeadValue),
		generations:      make(map[string]map[string]self.Generation),
		localSourceIndex: make(map[string]map[string]bool),
		intents:          make(map[string]map[string]PublicationIntent),
		publications:     make(map[string][]PublicationRecord),
		quarantine:       QuarantineState{Schema: self.SchemaVersion, Entries: []QuarantineEntry{}, UpdatedAt: now},
		revocations:      []RevocationRecord{},
		tombstones:       []Tombstone{},
		leases:           make(map[string]map[string]ReaderLease),
		fences:           make(map[string]subjectFenceRecord),
	}

	if err := s.initAndRecoverDisk(); err != nil {
		_ = lh.Close()
		s.lockHandle = nil
		return nil, err
	}
	return s, nil
}

func applyOptions(opts []Option) storeConfig {
	cfg := storeConfig{
		clock:     func() time.Time { return time.Now().UTC() },
		durableFS: durable.OSFS{},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.durableFS == nil {
		cfg.durableFS = durable.OSFS{}
	}
	return cfg
}

// Close releases the exclusive OS file lock (if disk-backed) and marks the
// Store closed. Calling Close multiple times is safe and idempotent.
func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	lh := s.lockHandle
	s.lockHandle = nil
	s.mu.Unlock()
	if lh != nil {
		return lh.Close()
	}
	return nil
}

// Root returns the absolute on-disk store path, or "" for in-memory stores.
func (s *Store) Root() string { return s.root }

// IsMemory reports whether the store is purely in-memory.
func (s *Store) IsMemory() bool { return s.inMemory }

// SetFaultHook updates the runtime fault-injection hook safely.
func (s *Store) SetFaultHook(fn FaultHook) {
	s.mu.Lock()
	s.faultHook = fn
	s.mu.Unlock()
}

// FailNextMemPhase arms a one-shot simulated durable.Phase fault for in-memory
// mode (mirroring FaultFS.FailNext for disk mode).
func (s *Store) FailNextMemPhase(phase durable.Phase, targetSubstr string, err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	s.memPhaseFaults[phase] = append(s.memPhaseFaults[phase], phaseFaultRule{
		targetSubstr: targetSubstr,
		err:          err,
	})
	s.mu.Unlock()
}

func (s *Store) popMemPhaseFaultLocked(phase durable.Phase, target string) error {
	rules := s.memPhaseFaults[phase]
	for i, r := range rules {
		if r.targetSubstr == "" || strings.Contains(target, r.targetSubstr) {
			s.memPhaseFaults[phase] = append(rules[:i], rules[i+1:]...)
			return r.err
		}
	}
	return nil
}

func (s *Store) currentFaultHook() FaultHook {
	s.mu.Lock()
	fn := s.faultHook
	s.mu.Unlock()
	return fn
}

func (s *Store) checkOpenLocked() error {
	if s == nil || s.closed {
		return unavailableErr("store closed", ErrClosed)
	}
	return nil
}

func (s *Store) checkRetentionPolicyLocked() error {
	if !s.requireRetention {
		return nil
	}
	if s.retention == nil || !s.retention.AllowsPersistence() {
		return invalidErr("no retention policy configured for persistent audience content", ErrNoRetentionPolicy)
	}
	return nil
}

func (s *Store) objectPath(digest self.Digest) string {
	h := digest.Hex()
	return filepath.Join(s.root, dirObjects, h[:2], h)
}

func (s *Store) headPath(partKey string) string {
	return filepath.Join(s.root, dirHeads, partKey+".json")
}

func (s *Store) manifestDir(partKey string) string {
	return filepath.Join(s.root, dirManifests, partKey)
}

func (s *Store) manifestPath(partKey, genID string) string {
	return filepath.Join(s.root, dirManifests, partKey, safeIDHash("gen", genID)+".json")
}

func (s *Store) manifestSumPath(partKey, genID string) string {
	return filepath.Join(s.root, dirManifests, partKey, safeIDHash("gen", genID)+".sha256")
}

func (s *Store) manifestMetaPath(partKey, genID string) string {
	return filepath.Join(s.root, dirManifests, partKey, safeIDHash("gen", genID)+".meta")
}

func (s *Store) intentPath(partKey, opID string) string {
	return filepath.Join(s.root, dirIntents, partKey, safeIDHash("intent", opID)+".json")
}

func (s *Store) publicationPath(partKey string) string {
	return filepath.Join(s.root, dirPublications, partKey+".json")
}

func (s *Store) fencePath(subject self.Subject) string {
	return filepath.Join(s.root, dirFences, subject.Key()+".json")
}

// Put stores immutable canonical object bytes under digest after verifying
// sha256(data) == digest. Existing valid identical objects are idempotent;
// corrupt/truncated existing objects trigger quarantine and return DiagCorrupt.
func (s *Store) Put(ctx context.Context, digest self.Digest, data []byte) error {
	if err := ctx.Err(); err != nil {
		return unavailableErr("put cancelled", err)
	}
	if err := digest.Validate(); err != nil {
		return err
	}
	if len(data) > self.MaxObjectBytes {
		return wrapSuiErr(self.DiagBudgetExceeded, fmt.Sprintf("object size %d exceeds MaxObjectBytes %d", len(data), self.MaxObjectBytes), self.ErrBudgetExceeded)
	}
	if got := self.DigestBytes(data); got != digest {
		return corruptErr(fmt.Sprintf("object digest mismatch: want %s got %s", digest, got), ErrDigestMismatch)
	}

	s.mu.Lock()
	if err := s.checkOpenLocked(); err != nil {
		s.mu.Unlock()
		return err
	}
	if s.isDigestQuarantinedLocked(digest) {
		s.mu.Unlock()
		return corruptErr(fmt.Sprintf("object %s is quarantined", digest), ErrQuarantined, ErrDigestMismatch)
	}
	if s.isObjectGloballyReclaimedLocked(digest) {
		s.mu.Unlock()
		return conflictErr(fmt.Sprintf("object %s is tombstoned", digest), ErrTombstoned)
	}
	inMem := s.inMemory
	hook := s.currentFaultHookLocked()
	s.mu.Unlock()

	if err := invokeHook(ctx, hook, HookBeforeStagingWrite, string(digest)); err != nil {
		return err
	}

	if inMem {
		return s.putMemory(ctx, digest, data, hook)
	}
	return s.putDisk(ctx, digest, data, hook)
}

func (s *Store) currentFaultHookLocked() FaultHook {
	return s.faultHook
}

func (s *Store) putMemory(ctx context.Context, digest self.Digest, data []byte, hook FaultHook) error {
	if err := invokeHook(ctx, hook, HookAfterStagingWrite, string(digest)); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return err
	}
	if err := s.popMemPhaseFaultLocked(durable.PhaseWrite, string(digest)); err != nil {
		return wrapSuiErr(self.DiagUnavailable, "simulated staging write failure", durable.ErrNotReplaced, err)
	}
	if err := s.popMemPhaseFaultLocked(durable.PhaseRename, string(digest)); err != nil {
		return wrapSuiErr(self.DiagUnavailable, "simulated object rename failure", durable.ErrNotReplaced, err)
	}
	if existing, ok := s.objects[digest]; ok {
		if self.DigestBytes(existing) != digest {
			s.addQuarantineLocked(QuarantineEntry{
				ID:         "q-obj-" + digest.Hex()[:16],
				Kind:       QuarantineCorruptObject,
				Digest:     digest,
				Reason:     "existing object failed SHA-256 verification",
				DetectedAt: s.clock().UTC(),
			})
			return corruptErr("existing object corrupt", ErrDigestMismatch, ErrQuarantined)
		}
		if bytes.Equal(existing, data) {
			return nil
		}
	}
	if err := s.popMemPhaseFaultLocked(durable.PhaseSyncDir, string(digest)); err != nil {
		s.objects[digest] = slices.Clone(data)
		s.addQuarantineLocked(QuarantineEntry{
			ID:         "q-dir-" + digest.Hex()[:16],
			Kind:       QuarantineUncertainDirSync,
			Digest:     digest,
			Target:     string(digest),
			Phase:      string(durable.PhaseSyncDir),
			Reason:     err.Error(),
			DetectedAt: s.clock().UTC(),
		})
		return uncertainErr("object visible with uncertain directory durability", durable.ErrDurabilityUnknown, ErrQuarantined, err)
	}
	s.objects[digest] = slices.Clone(data)
	return nil
}

func (s *Store) putDisk(ctx context.Context, digest self.Digest, data []byte, hook FaultHook) error {
	target := s.objectPath(digest)
	shardDir := filepath.Dir(target)

	s.mu.Lock()
	if err := s.checkOpenLocked(); err != nil {
		s.mu.Unlock()
		return err
	}
	if err := ensureSafeDir(s.root, shardDir); err != nil {
		s.mu.Unlock()
		return err
	}
	existing, rerr := readSafeFile(s.root, target)
	if rerr == nil {
		if self.DigestBytes(existing) != digest {
			s.addQuarantineAndPersistLocked(QuarantineEntry{
				ID:         "q-obj-" + digest.Hex()[:16],
				Kind:       QuarantineCorruptObject,
				Digest:     digest,
				Target:     target,
				Reason:     "existing object on disk failed SHA-256 verification",
				DetectedAt: s.clock().UTC(),
			})
			s.mu.Unlock()
			return corruptErr("existing object on disk corrupt or truncated", ErrDigestMismatch, ErrQuarantined)
		}
		if bytes.Equal(existing, data) {
			s.mu.Unlock()
			return nil
		}
	} else if !errors.Is(rerr, os.ErrNotExist) {
		s.mu.Unlock()
		return rerr
	}
	baseFS := s.durableFS
	s.mu.Unlock()

	outcome, err := atomicReplaceBytes(s.root, baseFS, target, data, func(tempPath, finalTarget string) error {
		if err := invokeHook(ctx, hook, HookAfterStagingWrite, tempPath); err != nil {
			return err
		}
		if err := verifyStagedObjectSHA256(tempPath, digest); err != nil {
			s.mu.Lock()
			s.addQuarantineAndPersistLocked(QuarantineEntry{
				ID:         "q-stg-" + digest.Hex()[:16],
				Kind:       QuarantineCorruptObject,
				Digest:     digest,
				Target:     tempPath,
				Reason:     err.Error(),
				DetectedAt: s.clock().UTC(),
			})
			s.mu.Unlock()
			return err
		}
		return nil
	})
	if err == nil {
		return nil
	}
	if outcome == durable.OutcomeNotReplaced {
		return err
	}
	s.mu.Lock()
	s.addQuarantineAndPersistLocked(QuarantineEntry{
		ID:         "q-dir-" + digest.Hex()[:16],
		Kind:       QuarantineUncertainDirSync,
		Digest:     digest,
		Target:     target,
		Phase:      string(durable.PhaseSyncDir),
		Reason:     err.Error(),
		DetectedAt: s.clock().UTC(),
	})
	s.mu.Unlock()
	return uncertainErr("object written with uncertain directory sync", durable.ErrDurabilityUnknown, ErrQuarantined, err)
}

// Get reads object bytes for digest and verifies SHA-256 integrity on every read.
// Corrupt or truncated objects trigger quarantine and return DiagCorrupt.
func (s *Store) Get(ctx context.Context, digest self.Digest) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, unavailableErr("get cancelled", err)
	}
	if err := digest.Validate(); err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return nil, err
	}
	if s.isObjectGloballyReclaimedLocked(digest) {
		return nil, unavailableErr(fmt.Sprintf("object %s is tombstoned", digest), ErrTombstoned, self.ErrNotFound)
	}
	if s.isDigestQuarantinedLocked(digest) {
		return nil, corruptErr(fmt.Sprintf("object %s is quarantined", digest), ErrQuarantined, ErrDigestMismatch)
	}

	if s.inMemory {
		raw, ok := s.objects[digest]
		if !ok {
			return nil, unavailableErr("object not found", self.ErrNotFound)
		}
		if got := self.DigestBytes(raw); got != digest {
			s.addQuarantineLocked(QuarantineEntry{
				ID:         "q-obj-" + digest.Hex()[:16],
				Kind:       QuarantineCorruptObject,
				Digest:     digest,
				Reason:     fmt.Sprintf("in-memory object digest mismatch: want %s got %s", digest, got),
				DetectedAt: s.clock().UTC(),
			})
			return nil, corruptErr("object SHA-256 mismatch or truncated", ErrDigestMismatch, ErrQuarantined)
		}
		return slices.Clone(raw), nil
	}

	target := s.objectPath(digest)
	raw, err := readSafeFile(s.root, target)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, unavailableErr("object not found", self.ErrNotFound)
		}
		return nil, err
	}
	if got := self.DigestBytes(raw); got != digest {
		s.addQuarantineAndPersistLocked(QuarantineEntry{
			ID:         "q-obj-" + digest.Hex()[:16],
			Kind:       QuarantineCorruptObject,
			Digest:     digest,
			Target:     target,
			Reason:     fmt.Sprintf("on-disk object digest mismatch: want %s got %s (len=%d)", digest, got, len(raw)),
			DetectedAt: s.clock().UTC(),
		})
		return nil, corruptErr("object SHA-256 mismatch or truncated", ErrDigestMismatch, ErrQuarantined)
	}
	return raw, nil
}

// Has verifies whether a valid, uncorrupted object exists for digest.
func (s *Store) Has(ctx context.Context, digest self.Digest) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, unavailableErr("has cancelled", err)
	}
	if err := digest.Validate(); err != nil {
		return false, err
	}
	_, err := s.Get(ctx, digest)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, self.ErrNotFound) {
		return false, nil
	}
	return false, err
}

// ListObjectDigests returns sorted digests currently stored on disk or memory.
func (s *Store) ListObjectDigests(ctx context.Context) ([]self.Digest, error) {
	if err := ctx.Err(); err != nil {
		return nil, unavailableErr("list objects cancelled", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return nil, err
	}
	if s.inMemory {
		out := make([]self.Digest, 0, len(s.objects))
		for d := range s.objects {
			out = append(out, d)
		}
		slices.Sort(out)
		return out, nil
	}
	return s.listDiskObjectDigestsLocked()
}

func (s *Store) listDiskObjectDigestsLocked() ([]self.Digest, error) {
	objRoot := filepath.Join(s.root, dirObjects)
	if err := checkPathChainSafe(s.root, objRoot, true); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	shards, err := os.ReadDir(objRoot)
	if err != nil {
		return nil, err
	}
	var out []self.Digest
	for _, sh := range shards {
		name := sh.Name()
		if strings.HasPrefix(name, ".tmp-") {
			continue
		}
		shPath := filepath.Join(objRoot, name)
		if err := checkPathChainSafe(s.root, shPath, true); err != nil {
			return nil, err
		}
		files, err := os.ReadDir(shPath)
		if err != nil {
			return nil, err
		}
		for _, f := range files {
			fname := f.Name()
			if strings.HasPrefix(fname, ".tmp-") {
				continue
			}
			fpath := filepath.Join(shPath, fname)
			if err := checkPathChainSafe(s.root, fpath, false); err != nil {
				return nil, err
			}
			d, derr := self.ParseDigest(self.DigestPrefixSHA256 + fname)
			if derr != nil {
				return nil, corruptErr("unexpected non-digest object filename "+fname, derr)
			}
			if name != d.Hex()[:2] {
				return nil, corruptErr("object shard/digest mismatch: " + name + "/" + fname)
			}
			out = append(out, d)
		}
	}
	slices.Sort(out)
	return out, nil
}

// DeleteObject deletes an unreachable object after confirming it is not
// referenced by any active head generation, unexpired reader lease, or pending intent.
func (s *Store) DeleteObject(ctx context.Context, digest self.Digest) error {
	if err := ctx.Err(); err != nil {
		return unavailableErr("delete object cancelled", err)
	}
	if err := digest.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return err
	}
	if s.quarantine.Active {
		return corruptErr("cannot delete objects while store is quarantined", ErrQuarantined)
	}
	if s.isDigestProtectedLocked(digest, s.clock().UTC()) {
		return conflictErr(fmt.Sprintf("object %s is protected by active head, lease, or pending intent", digest), ErrProtectedByActive)
	}
	if s.inMemory {
		delete(s.objects, digest)
		return nil
	}
	outcome, err := removeFileDurable(s.root, s.durableFS, s.objectPath(digest))
	if err != nil {
		if outcome == durable.OutcomeDurabilityUnknown {
			s.addQuarantineAndPersistLocked(QuarantineEntry{
				ID:         "q-del-" + digest.Hex()[:16],
				Kind:       QuarantineUncertainDirSync,
				Digest:     digest,
				Target:     s.objectPath(digest),
				Phase:      string(durable.PhaseSyncDir),
				Reason:     err.Error(),
				DetectedAt: s.clock().UTC(),
			})
			return uncertainErr("delete object directory sync uncertain", durable.ErrDurabilityUnknown, ErrQuarantined, err)
		}
		return err
	}
	return nil
}

// GetHead returns the committed HeadValue for (subject, partition), or (zero, false, nil)
// if none exists. Fails closed if the partition is quarantined.
func (s *Store) GetHead(ctx context.Context, subject self.Subject, partition string) (self.HeadValue, bool, error) {
	if err := ctx.Err(); err != nil {
		return self.HeadValue{}, false, unavailableErr("get head cancelled", err)
	}
	if err := subject.Validate(); err != nil {
		return self.HeadValue{}, false, err
	}
	if err := validateBoundedID("partition", partition); err != nil {
		return self.HeadValue{}, false, err
	}

	partKey := partitionKeyHex(subject, partition)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return self.HeadValue{}, false, err
	}
	if qEntry, q := s.partitionQuarantineLocked(subject, partition); q {
		reason := safeQuarantineReason(qEntry, subject)
		if qEntry.Kind.IsDurabilityUncertain() {
			return self.HeadValue{}, false, wrapScopedErr(self.DiagOutcomeUncertain, partition, reason, ErrQuarantined, durable.ErrDurabilityUnknown)
		}
		return self.HeadValue{}, false, wrapScopedErr(self.DiagCorrupt, partition, reason, ErrQuarantined, self.ErrCorrupt)
	}

	if s.inMemory {
		h, ok := s.heads[partKey]
		return h, ok, nil
	}
	return s.readHeadFileLocked(subject, partition, partKey)
}

// InspectHeadRaw reads the raw committed head file bypassing quarantine blocks
// so reconciliation diagnostics can inspect visible on-disk state.
func (s *Store) InspectHeadRaw(ctx context.Context, subject self.Subject, partition string) (self.HeadValue, bool, error) {
	if err := ctx.Err(); err != nil {
		return self.HeadValue{}, false, unavailableErr("inspect head cancelled", err)
	}
	if err := subject.Validate(); err != nil {
		return self.HeadValue{}, false, err
	}
	if err := validateBoundedID("partition", partition); err != nil {
		return self.HeadValue{}, false, err
	}
	partKey := partitionKeyHex(subject, partition)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return self.HeadValue{}, false, err
	}
	if s.inMemory {
		h, ok := s.heads[partKey]
		return h, ok, nil
	}
	return s.readHeadFileLocked(subject, partition, partKey)
}

func (s *Store) readHeadFileLocked(subject self.Subject, partition, partKey string) (self.HeadValue, bool, error) {
	var h self.HeadValue
	found, err := decodeStrictJSONFile(s.root, s.headPath(partKey), &h)
	if err != nil {
		if found {
			s.addQuarantineAndPersistLocked(QuarantineEntry{
				ID:           "q-head-" + partKey[:16],
				Kind:         QuarantineCorruptHead,
				Subject:      subjectPtr(subject),
				Partition:    partition,
				PartitionKey: partKey,
				Target:       s.headPath(partKey),
				Reason:       err.Error(),
				DetectedAt:   s.clock().UTC(),
			})
		}
		return self.HeadValue{}, false, err
	}
	if !found {
		return self.HeadValue{}, false, nil
	}
	if err := h.Validate(); err != nil {
		s.addQuarantineAndPersistLocked(QuarantineEntry{
			ID:           "q-head-" + partKey[:16],
			Kind:         QuarantineCorruptHead,
			Subject:      subjectPtr(subject),
			Partition:    partition,
			PartitionKey: partKey,
			Target:       s.headPath(partKey),
			Reason:       err.Error(),
			DetectedAt:   s.clock().UTC(),
		})
		return self.HeadValue{}, false, corruptErr("invalid persisted head", err, ErrQuarantined)
	}
	if !h.Subject.Equal(subject) || h.Partition != partition {
		return self.HeadValue{}, false, conflictErr("head file subject/partition mismatch")
	}
	return h, true, nil
}

// CompareAndSwapHead atomically advances the mutable head for (next.Subject, next.Partition)
// only when the current head matches expected (or absent when expected == nil),
// sequence increments monotonically by exactly 1, parentID matches expected,
// ownerEpoch is non-stale, and the partition is not quarantined.
func (s *Store) CompareAndSwapHead(ctx context.Context, expected *self.HeadValue, next self.HeadValue) (self.HeadValue, error) {
	if err := ctx.Err(); err != nil {
		return self.HeadValue{}, unavailableErr("cas head cancelled", err)
	}
	if err := next.Validate(); err != nil {
		return self.HeadValue{}, err
	}
	if expected != nil {
		if err := expected.Validate(); err != nil {
			return self.HeadValue{}, err
		}
		if !expected.Subject.Equal(next.Subject) || expected.Partition != next.Partition {
			return self.HeadValue{}, conflictErr("expected and next heads refer to different partitions")
		}
		if next.Sequence != expected.Sequence+1 {
			return self.HeadValue{}, conflictErr(fmt.Sprintf("sequence must increment monotonically by 1 (%d -> %d)", expected.Sequence, next.Sequence))
		}
		if next.ParentID != expected.GenerationID {
			return self.HeadValue{}, conflictErr(fmt.Sprintf("next.parentId %q != expected.generationId %q", next.ParentID, expected.GenerationID))
		}
		if next.OwnerEpoch < expected.OwnerEpoch {
			return self.HeadValue{}, staleErr(fmt.Sprintf("stale owner epoch %d < %d", next.OwnerEpoch, expected.OwnerEpoch))
		}
	}

	partKey := partitionKeyHex(next.Subject, next.Partition)

	s.mu.Lock()
	if err := s.checkOpenLocked(); err != nil {
		s.mu.Unlock()
		return self.HeadValue{}, err
	}
	if err := s.checkRetentionPolicyLocked(); err != nil {
		s.mu.Unlock()
		return self.HeadValue{}, err
	}
	hook := s.faultHook
	s.mu.Unlock()

	if err := invokeHook(ctx, hook, HookBeforeHeadReplace, next.GenerationID); err != nil {
		return self.HeadValue{}, err
	}

	// Step B: serialized check + atomic head replacement.
	s.mu.Lock()
	if err := s.checkOpenLocked(); err != nil {
		s.mu.Unlock()
		return self.HeadValue{}, err
	}
	if qEntry, q := s.partitionQuarantineLocked(next.Subject, next.Partition); q {
		reason := safeQuarantineReason(qEntry, next.Subject)
		s.mu.Unlock()
		if qEntry.Kind.IsDurabilityUncertain() {
			return self.HeadValue{}, uncertainErr("partition quarantined pending durability reconciliation: "+reason, ErrQuarantined, durable.ErrDurabilityUnknown)
		}
		return self.HeadValue{}, corruptErr("partition quarantined: "+reason, ErrQuarantined)
	}
	if fence, hasFence := s.fences[next.Subject.Key()]; hasFence {
		if next.OwnerEpoch != fence.Epoch {
			s.mu.Unlock()
			return self.HeadValue{}, staleErr(fmt.Sprintf("owner epoch %d != active fence epoch %d", next.OwnerEpoch, fence.Epoch))
		}
		if !s.clock().UTC().Before(fence.ExpiresAt) {
			s.mu.Unlock()
			return self.HeadValue{}, staleErr("publish fence expired")
		}
	}
	if s.isGenerationTombstonedLocked(next.Subject, next.Partition, next.GenerationID) {
		s.mu.Unlock()
		return self.HeadValue{}, conflictErr(fmt.Sprintf("generation %q is tombstoned", next.GenerationID), ErrTombstoned)
	}
	if s.isGenerationRevokedLocked(next.Subject, next.Partition, next.GenerationID) {
		s.mu.Unlock()
		return self.HeadValue{}, conflictErr(fmt.Sprintf("generation %q or partition is revoked", next.GenerationID), ErrRevoked)
	}

	var cur self.HeadValue
	var hasCur bool
	if s.inMemory {
		cur, hasCur = s.heads[partKey]
	} else {
		var rerr error
		cur, hasCur, rerr = s.readHeadFileLocked(next.Subject, next.Partition, partKey)
		if rerr != nil {
			s.mu.Unlock()
			return self.HeadValue{}, rerr
		}
	}

	if expected == nil {
		if hasCur {
			s.mu.Unlock()
			return cur, staleErr("head already exists when expected nil")
		}
	} else {
		if !hasCur {
			s.mu.Unlock()
			return self.HeadValue{}, staleErr("no current head for expected parent")
		}
		if cur != *expected {
			s.mu.Unlock()
			return cur, staleErr(fmt.Sprintf("expected head (%s, seq=%d) != current (%s, seq=%d)", expected.GenerationID, expected.Sequence, cur.GenerationID, cur.Sequence))
		}
	}

	// Require a complete, matching generation manifest and verified facet/index objects before publishing head.
	if err := s.verifyHeadManifestLocked(partKey, next); err != nil {
		s.mu.Unlock()
		return self.HeadValue{}, err
	}

	if s.inMemory {
		if err := s.popMemPhaseFaultLocked(durable.PhaseRename, next.GenerationID); err != nil {
			s.mu.Unlock()
			return self.HeadValue{}, wrapSuiErr(self.DiagUnavailable, "head rename failed", durable.ErrNotReplaced, err)
		}
		s.heads[partKey] = next
		if err := s.popMemPhaseFaultLocked(durable.PhaseSyncDir, next.GenerationID); err != nil {
			s.addQuarantineLocked(QuarantineEntry{
				ID:           "q-headsync-" + partKey[:12] + "-" + next.GenerationID,
				Kind:         QuarantineUncertainDirSync,
				Subject:      subjectPtr(next.Subject),
				Partition:    next.Partition,
				PartitionKey: partKey,
				GenerationID: next.GenerationID,
				OperationID:  next.PublicationOperation,
				Target:       s.headPath(partKey),
				Phase:        string(durable.PhaseSyncDir),
				Reason:       err.Error(),
				DetectedAt:   s.clock().UTC(),
			})
			s.mu.Unlock()
			return self.HeadValue{}, uncertainErr("head visible but directory durability uncertain", durable.ErrDurabilityUnknown, ErrQuarantined, err)
		}
		hook = s.faultHook
		s.mu.Unlock()
	} else {
		raw, merr := marshalDeterministicJSON(next)
		if merr != nil {
			s.mu.Unlock()
			return self.HeadValue{}, merr
		}
		headFile := s.headPath(partKey)
		outcome, rerr := atomicReplaceBytes(s.root, s.durableFS, headFile, raw, nil)
		if rerr != nil {
			if outcome == durable.OutcomeNotReplaced {
				s.mu.Unlock()
				return self.HeadValue{}, rerr
			}
			s.heads[partKey] = next
			s.addQuarantineAndPersistLocked(QuarantineEntry{
				ID:           "q-headsync-" + partKey[:12] + "-" + next.GenerationID,
				Kind:         QuarantineUncertainDirSync,
				Subject:      subjectPtr(next.Subject),
				Partition:    next.Partition,
				PartitionKey: partKey,
				GenerationID: next.GenerationID,
				OperationID:  next.PublicationOperation,
				Target:       headFile,
				Phase:        string(durable.PhaseSyncDir),
				Reason:       rerr.Error(),
				DetectedAt:   s.clock().UTC(),
			})
			s.mu.Unlock()
			return self.HeadValue{}, uncertainErr("head visible on disk but directory sync uncertain", durable.ErrDurabilityUnknown, ErrQuarantined, rerr)
		}
		s.heads[partKey] = next
		hook = s.faultHook
		s.mu.Unlock()
	}

	// Step C: HookAfterHeadReplace fires after head file replacement succeeded,
	// before publication index and intent completion are persisted.
	if err := invokeHook(ctx, hook, HookAfterHeadReplace, next.GenerationID); err != nil {
		return self.HeadValue{}, err
	}

	// Step D: Record durable publication index entry & update matching intent.
	s.mu.Lock()
	if err := s.recordCommittedHeadLocked(partKey, next); err != nil {
		s.mu.Unlock()
		return self.HeadValue{}, err
	}
	hook = s.faultHook
	s.mu.Unlock()

	// Step E: Post-commit ack loss simulation after durable commit & index update.
	if err := invokeHook(ctx, hook, HookPostCommitAckLoss, next.PublicationOperation); err != nil {
		return self.HeadValue{}, uncertainErr("post-commit acknowledgement lost", ErrPostCommitAckLoss, err)
	}
	return next, nil
}

func (s *Store) recordCommittedHeadLocked(partKey string, head self.HeadValue) error {
	now := s.clock().UTC()
	var cutDigest self.Digest
	if byOp := s.intents[partKey]; byOp != nil {
		if intent, ok := byOp[head.PublicationOperation]; ok {
			cutDigest = intent.CutDigest
			intent.Status = IntentCommitted
			cp := head
			intent.CommittedHead = &cp
			intent.UpdatedAt = now
			intent.Reason = ""
			if err := s.saveIntentLocked(intent); err != nil {
				return err
			}
		}
	}

	recs := slices.Clone(s.publications[partKey])
	already := false
	for _, r := range recs {
		if r.OperationID == head.PublicationOperation && r.GenerationID == head.GenerationID {
			already = true
			break
		}
	}
	if !already {
		recs = append(recs, PublicationRecord{
			Schema:        self.SchemaVersion,
			OperationID:   head.PublicationOperation,
			Subject:       head.Subject,
			Partition:     head.Partition,
			GenerationID:  head.GenerationID,
			ParentID:      head.ParentID,
			Sequence:      head.Sequence,
			LogicalDigest: head.LogicalDigest,
			CutDigest:     cutDigest,
			OwnerEpoch:    head.OwnerEpoch,
			CommittedAt:   now,
		})
		sort.Slice(recs, func(i, j int) bool {
			if recs[i].Sequence != recs[j].Sequence {
				return recs[i].Sequence < recs[j].Sequence
			}
			return recs[i].OperationID < recs[j].OperationID
		})
		if !s.inMemory {
			raw, err := marshalDeterministicJSON(recs)
			if err != nil {
				return err
			}
			outcome, rerr := atomicReplaceBytes(s.root, s.durableFS, s.publicationPath(partKey), raw, nil)
			if rerr != nil {
				if outcome == durable.OutcomeDurabilityUnknown {
					s.publications[partKey] = recs
					s.addQuarantineAndPersistLocked(QuarantineEntry{
						ID:           "q-pubidx-" + partKey[:16],
						Kind:         QuarantineUncertainDirSync,
						Subject:      subjectPtr(head.Subject),
						Partition:    head.Partition,
						PartitionKey: partKey,
						GenerationID: head.GenerationID,
						OperationID:  head.PublicationOperation,
						Target:       s.publicationPath(partKey),
						Phase:        string(durable.PhaseSyncDir),
						Reason:       rerr.Error(),
						DetectedAt:   now,
					})
					return uncertainErr("publication index directory sync uncertain", durable.ErrDurabilityUnknown, ErrQuarantined, rerr)
				}
				return rerr
			}
		}
		s.publications[partKey] = recs
	}
	return nil
}

func (s *Store) isObjectGloballyReclaimedLocked(digest self.Digest) bool {
	for _, t := range s.tombstones {
		if t.Kind == TombstoneObject && t.TargetDigest == digest && t.ReclaimedObject {
			return true
		}
	}
	return false
}

func (s *Store) isObjectTombstonedForScopeLocked(subject self.Subject, partition string, digest self.Digest) bool {
	for _, t := range s.tombstones {
		if t.TargetDigest == "" || t.TargetDigest != digest {
			continue
		}
		if t.Kind != TombstoneObject && t.Kind != TombstoneOptionalData {
			continue
		}
		if t.Subject.Equal(subject) && (t.Partition == "" || t.Partition == partition) {
			return true
		}
	}
	return false
}

func (s *Store) isGenerationTombstonedLocked(subject self.Subject, partition, generationID string) bool {
	for _, t := range s.tombstones {
		if !t.Subject.Equal(subject) {
			continue
		}
		if t.Partition != "" && t.Partition != partition {
			continue
		}
		if t.Kind == TombstoneGeneration && t.GenerationID == generationID {
			return true
		}
	}
	return false
}

func (s *Store) isGenerationRevokedLocked(subject self.Subject, partition, _ string) bool {
	for _, r := range s.revocations {
		if !r.Subject.Equal(subject) {
			continue
		}
		if r.Partition != "" && r.Partition == partition && r.SourceID == "" && r.RecordKey == "" && r.AccessLabel == "" {
			return true
		}
	}
	return false
}

func (s *Store) isDigestQuarantinedLocked(digest self.Digest) bool {
	for _, e := range s.quarantine.Entries {
		if e.Digest == digest && e.PartitionKey == "" && e.Subject == nil && e.Kind != QuarantineMissingObject {
			return true
		}
	}
	return false
}

func (s *Store) targetPartitionKeyLocked(target string) string {
	if s.root == "" || target == "" {
		return ""
	}
	rel, err := filepath.Rel(s.root, filepath.Clean(target))
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return ""
	}
	parts := strings.Split(rel, string(os.PathSeparator))
	if len(parts) < 2 {
		return ""
	}
	switch parts[0] {
	case dirHeads, dirPublications:
		if len(parts) == 2 && strings.HasSuffix(parts[1], ".json") {
			return strings.TrimSuffix(parts[1], ".json")
		}
	case dirManifests, dirIntents:
		return parts[1]
	}
	return ""
}

func (s *Store) quarantineEntryAppliesToPartitionLocked(e QuarantineEntry, subject self.Subject, partition, partKey string) bool {
	if e.PartitionKey != "" {
		return e.PartitionKey == partKey && (e.Subject == nil || e.Subject.Equal(subject))
	}
	if e.Subject != nil {
		return e.Subject.Equal(subject) && (e.Partition == "" || e.Partition == partition)
	}
	if pk := s.targetPartitionKeyLocked(e.Target); pk != "" {
		return pk == partKey
	}
	return false
}

func safeQuarantineReason(e QuarantineEntry, subject self.Subject) string {
	if e.Subject != nil && !e.Subject.Equal(subject) {
		return "partition quarantined"
	}
	if e.PartitionKey == "" && e.Subject == nil && e.Partition == "" {
		return "partition quarantined pending recovery"
	}
	return e.Reason
}

func (s *Store) partitionQuarantineLocked(subject self.Subject, partition string) (QuarantineEntry, bool) {
	partKey := partitionKeyHex(subject, partition)
	for _, e := range s.quarantine.Entries {
		if s.quarantineEntryAppliesToPartitionLocked(e, subject, partition, partKey) {
			return e, true
		}
	}
	return QuarantineEntry{}, false
}

func (s *Store) addQuarantineLocked(entry QuarantineEntry) {
	for _, existing := range s.quarantine.Entries {
		if existing.Kind == entry.Kind &&
			subjectsEqualPtr(existing.Subject, entry.Subject) &&
			existing.PartitionKey == entry.PartitionKey &&
			existing.Partition == entry.Partition &&
			existing.GenerationID == entry.GenerationID &&
			existing.Digest == entry.Digest &&
			existing.OperationID == entry.OperationID &&
			existing.Target == entry.Target {
			s.quarantine.Active = true
			return
		}
	}
	s.quarantine.Active = true
	s.quarantine.Entries = append(s.quarantine.Entries, entry)
	s.quarantine.UpdatedAt = s.clock().UTC()
}

func (s *Store) addQuarantineAndPersistLocked(entry QuarantineEntry) {
	s.addQuarantineLocked(entry)
	if s.inMemory {
		return
	}
	raw, err := marshalDeterministicJSON(s.quarantine)
	if err != nil {
		return
	}
	_, _ = atomicReplaceBytes(s.root, s.durableFS, filepath.Join(s.root, fileQuarantine), raw, nil)
}

func (s *Store) persistQuarantineLocked() error {
	if s.inMemory {
		return nil
	}
	raw, err := marshalDeterministicJSON(s.quarantine)
	if err != nil {
		return err
	}
	outcome, rerr := atomicReplaceBytes(s.root, s.durableFS, filepath.Join(s.root, fileQuarantine), raw, nil)
	if rerr != nil && outcome == durable.OutcomeDurabilityUnknown {
		return uncertainErr("quarantine file directory sync uncertain", durable.ErrDurabilityUnknown, rerr)
	}
	return rerr
}

func (s *Store) verifyHeadManifestLocked(partKey string, head self.HeadValue) error {
	var gen self.Generation
	var ok bool
	if gens := s.generations[partKey]; gens != nil {
		gen, ok = gens[head.GenerationID]
	}
	if !s.inMemory {
		diskGen, rawDisk, meta, found, err := s.readDiskManifestTripleLocked(head.Subject, head.Partition, partKey, head.GenerationID, true)
		if err != nil {
			return err
		}
		if !found {
			return wrapSuiErr(self.DiagIncompleteHistory, fmt.Sprintf("missing generation manifest %q before head publication", head.GenerationID), ErrGenerationNotFound, self.ErrInvalid)
		}
		if !ok {
			return wrapSuiErr(self.DiagIncompleteHistory, fmt.Sprintf("missing generation manifest %q before head publication", head.GenerationID), ErrGenerationNotFound, self.ErrInvalid)
		}
		if !manifestMatchesHead(gen, head) {
			return conflictErr(fmt.Sprintf("generation manifest %q does not match candidate head", head.GenerationID))
		}
		requireSourceIdx := s.isLocalSourceIndexLocked(gen)
		rawCached, err := marshalDeterministicJSON(gen)
		if err != nil {
			return err
		}
		if !bytes.Equal(rawDisk, rawCached) || meta.LocalSourceIndex == nil || *meta.LocalSourceIndex != requireSourceIdx || !manifestMatchesHead(diskGen, head) {
			mPath := s.manifestPath(partKey, head.GenerationID)
			s.addQuarantineAndPersistLocked(QuarantineEntry{
				ID:           "q-manmis-" + partKey[:12] + "-" + head.GenerationID,
				Kind:         QuarantineCorruptManifest,
				Subject:      subjectPtr(head.Subject),
				Partition:    head.Partition,
				PartitionKey: partKey,
				GenerationID: head.GenerationID,
				Target:       mPath,
				Reason:       "on-disk manifest does not match staged generation or metadata",
				DetectedAt:   s.clock().UTC(),
			})
			return corruptErr(fmt.Sprintf("on-disk generation manifest %q mismatch", head.GenerationID), ErrQuarantined)
		}
		return s.verifyGenerationWithLocalIndexLocked(diskGen, requireSourceIdx)
	}
	if !ok {
		return wrapSuiErr(self.DiagIncompleteHistory, fmt.Sprintf("missing generation manifest %q before head publication", head.GenerationID), ErrGenerationNotFound, self.ErrInvalid)
	}
	if !manifestMatchesHead(gen, head) {
		return conflictErr(fmt.Sprintf("generation manifest %q does not match candidate head", head.GenerationID))
	}
	return s.verifyGenerationWithLocalIndexLocked(gen, s.isLocalSourceIndexLocked(gen))
}

func manifestMatchesHead(gen self.Generation, head self.HeadValue) bool {
	return gen.Subject.Equal(head.Subject) &&
		gen.Partition == head.Partition &&
		gen.GenerationID == head.GenerationID &&
		gen.Sequence == head.Sequence &&
		gen.ParentID == head.ParentID &&
		gen.LogicalDigest == head.LogicalDigest &&
		gen.PublicationOperation == head.PublicationOperation
}

func (s *Store) isLocalSourceIndexLocked(gen self.Generation) bool {
	if gen.SourceIndexRef.Digest == "" {
		return false
	}
	partKey := partitionKeyHex(gen.Subject, gen.Partition)
	if m := s.localSourceIndex[partKey]; m != nil {
		return m[gen.GenerationID]
	}
	return false
}

func (s *Store) verifyGenerationLocked(gen self.Generation) error {
	return s.verifyGenerationWithLocalIndexLocked(gen, s.isLocalSourceIndexLocked(gen))
}

func (s *Store) verifyGenerationWithLocalIndexLocked(gen self.Generation, requireSourceIdx bool) error {
	if err := gen.Validate(); err != nil {
		return err
	}
	for _, f := range gen.Facets {
		if err := s.verifyReferencedObjectLocked(gen, "facet "+string(f.Kind), f.ObjectRef.Digest, true); err != nil {
			return err
		}
	}
	if gen.SourceIndexRef.Digest != "" {
		if err := s.verifyReferencedObjectLocked(gen, "sourceIndex", gen.SourceIndexRef.Digest, requireSourceIdx); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) verifyReferencedObjectLocked(gen self.Generation, label string, d self.Digest, required bool) error {
	partKey := partitionKeyHex(gen.Subject, gen.Partition)
	if s.isObjectTombstonedForScopeLocked(gen.Subject, gen.Partition, d) || s.isObjectGloballyReclaimedLocked(d) {
		return unavailableErr(fmt.Sprintf("generation %q %s references tombstoned object %s", gen.GenerationID, label, d), ErrTombstoned)
	}
	if s.isDigestQuarantinedLocked(d) {
		s.addQuarantineAndPersistLocked(QuarantineEntry{
			ID:           "q-fac-" + partKey[:12] + "-" + d.Hex()[:12],
			Kind:         QuarantineCorruptObject,
			Subject:      subjectPtr(gen.Subject),
			Partition:    gen.Partition,
			PartitionKey: partKey,
			GenerationID: gen.GenerationID,
			Digest:       d,
			Reason:       fmt.Sprintf("%s object %s failed integrity hold", label, d),
			DetectedAt:   s.clock().UTC(),
		})
		return corruptErr(fmt.Sprintf("generation %q %s references quarantined object %s", gen.GenerationID, label, d), ErrQuarantined)
	}
	var raw []byte
	var err error
	var objTarget string
	if s.inMemory {
		var ok bool
		raw, ok = s.objects[d]
		if !ok {
			err = os.ErrNotExist
		}
	} else {
		objTarget = s.objectPath(d)
		raw, err = readSafeFile(s.root, objTarget)
	}
	if err != nil {
		if !required && errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if errors.Is(err, os.ErrNotExist) {
			s.addQuarantineAndPersistLocked(QuarantineEntry{
				ID:           "q-fac-" + partKey[:12] + "-" + d.Hex()[:12],
				Kind:         QuarantineMissingObject,
				Subject:      subjectPtr(gen.Subject),
				Partition:    gen.Partition,
				PartitionKey: partKey,
				GenerationID: gen.GenerationID,
				Digest:       d,
				Reason:       fmt.Sprintf("%s object %s missing: %v", label, d, err),
				DetectedAt:   s.clock().UTC(),
			})
			return corruptErr(fmt.Sprintf("generation %q %s object %s missing or corrupt", gen.GenerationID, label, d), ErrQuarantined, err)
		}
		now := s.clock().UTC()
		s.addQuarantineLocked(QuarantineEntry{
			ID:         "q-obj-" + d.Hex()[:16],
			Kind:       QuarantineCorruptObject,
			Digest:     d,
			Target:     objTarget,
			Reason:     fmt.Sprintf("object %s corrupt or unreadable", d),
			DetectedAt: now,
		})
		s.addQuarantineAndPersistLocked(QuarantineEntry{
			ID:           "q-fac-" + partKey[:12] + "-" + d.Hex()[:12],
			Kind:         QuarantineCorruptObject,
			Subject:      subjectPtr(gen.Subject),
			Partition:    gen.Partition,
			PartitionKey: partKey,
			GenerationID: gen.GenerationID,
			Digest:       d,
			Reason:       fmt.Sprintf("%s object %s unreadable: %v", label, d, err),
			DetectedAt:   now,
		})
		return corruptErr(fmt.Sprintf("generation %q %s object %s missing or corrupt", gen.GenerationID, label, d), ErrQuarantined, err)
	}
	if got := self.DigestBytes(raw); got != d {
		now := s.clock().UTC()
		s.addQuarantineLocked(QuarantineEntry{
			ID:         "q-obj-" + d.Hex()[:16],
			Kind:       QuarantineCorruptObject,
			Digest:     d,
			Target:     objTarget,
			Reason:     fmt.Sprintf("object %s SHA-256 mismatch or truncated", d),
			DetectedAt: now,
		})
		s.addQuarantineAndPersistLocked(QuarantineEntry{
			ID:           "q-fac-" + partKey[:12] + "-" + d.Hex()[:12],
			Kind:         QuarantineCorruptObject,
			Subject:      subjectPtr(gen.Subject),
			Partition:    gen.Partition,
			PartitionKey: partKey,
			GenerationID: gen.GenerationID,
			Digest:       d,
			Reason:       fmt.Sprintf("%s object %s SHA-256 mismatch (got %s, len=%d)", label, d, got, len(raw)),
			DetectedAt:   now,
		})
		return corruptErr(fmt.Sprintf("generation %q %s object %s truncated or corrupt", gen.GenerationID, label, d), ErrDigestMismatch, ErrQuarantined)
	}
	return nil
}

func markGenerationProtectedObjects(gen self.Generation, dst map[self.Digest]bool) {
	for _, f := range gen.Facets {
		dst[f.ObjectRef.Digest] = true
	}
	if gen.SourceIndexRef.Digest != "" {
		dst[gen.SourceIndexRef.Digest] = true
	}
}

func generationReferencesDigest(gen self.Generation, digest self.Digest) bool {
	if gen.SourceIndexRef.Digest == digest {
		return true
	}
	for _, f := range gen.Facets {
		if f.ObjectRef.Digest == digest {
			return true
		}
	}
	return false
}

func (s *Store) isDigestProtectedLocked(digest self.Digest, now time.Time) bool {
	for partKey, head := range s.heads {
		if gens := s.generations[partKey]; gens != nil {
			if gen, ok := gens[head.GenerationID]; ok {
				if generationReferencesDigest(gen, digest) {
					return true
				}
			}
		}
	}
	for pk, byID := range s.leases {
		for _, lease := range byID {
			if !lease.IsActive(now) {
				continue
			}
			if slices.Contains(lease.PinnedDigests, digest) {
				return true
			}
			if gens := s.generations[pk]; gens != nil {
				if gen, ok := gens[lease.GenerationID]; ok {
					if generationReferencesDigest(gen, digest) {
						return true
					}
				}
			}
		}
	}
	for pk, byOp := range s.intents {
		for _, intent := range byOp {
			if intent.Status == IntentPending || intent.Status == IntentUncertain {
				if gens := s.generations[pk]; gens != nil {
					if gen, ok := gens[intent.CandidateGenerationID]; ok {
						if generationReferencesDigest(gen, digest) {
							return true
						}
					}
				}
			}
		}
	}
	return false
}

func (s *Store) isDigestReferencedByForeignScopeLocked(subject self.Subject, partition string, digest self.Digest) bool {
	for _, gens := range s.generations {
		for _, gen := range gens {
			if gen.Subject.Equal(subject) && gen.Partition == partition {
				continue
			}
			if s.isGenerationTombstonedLocked(gen.Subject, gen.Partition, gen.GenerationID) {
				continue
			}
			if generationReferencesDigest(gen, digest) {
				return true
			}
		}
	}
	return false
}
