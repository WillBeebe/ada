package localstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
	"weak"

	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/mater/durable"
)

const (
	dirBridge            = "bridge"
	dirBridgeIntents     = "intents"
	dirBridgeRetention   = "retention"
	dirBridgeQuarantines = "quarantines"
	fileBridgeRevMeta    = "revocations_meta.json"
	fileBridgeTombMeta   = "tombstones_meta.json"
	fileBridgeLeaseMeta  = "leases_meta.json"
)

// NewLocalPublisherConfig constructs a self.LocalPublisherConfig wiring store
// into every narrow port required by self.LocalPublisher (ObjectStore, HeadStore,
// ObjectReclaimer, IntentStore, RevocationStore, TombstoneStore, RetentionStore,
// PartitionLister, LeaseTracker, and QuarantineStore). When policy is nil and
// store was opened with a persistence-allowing retention policy, that policy is
// bridged automatically.
func NewLocalPublisherConfig(store *Store, policy *self.RetentionPolicy) (self.LocalPublisherConfig, error) {
	if store == nil {
		return self.LocalPublisherConfig{}, invalidErr("store must not be nil")
	}
	if err := store.checkOpen(); err != nil {
		return self.LocalPublisherConfig{}, err
	}
	b, err := newStoreBridge(store)
	if err != nil {
		return self.LocalPublisherConfig{}, err
	}
	pol := cloneSelfRetentionPolicy(policy)
	if pol == nil {
		pol = convertStoreRetentionPolicy(store.retention)
	}
	return self.LocalPublisherConfig{
		Objects:         store,
		Heads:           store,
		Intents:         &intentBridge{b: b},
		Revocations:     &revocationBridge{b: b},
		Tombstones:      &tombstoneBridge{b: b},
		Retention:       &retentionBridge{b: b},
		Leases:          &leaseBridge{b: b},
		Quarantine:      &quarantineBridge{b: b},
		Reclaimer:       store,
		RetentionPolicy: pol,
		Clock:           store.clock,
	}, nil
}

// NewLocalPublisher constructs a self.LocalPublisher backed by store across all
// crash-safe persistence, quarantine, revocation, tombstone, lease, and GC ports.
func NewLocalPublisher(store *Store, policy *self.RetentionPolicy) (*self.LocalPublisher, error) {
	cfg, err := NewLocalPublisherConfig(store, policy)
	if err != nil {
		return nil, err
	}
	return self.NewLocalPublisher(cfg)
}

var (
	_ self.IntentStore     = (*intentBridge)(nil)
	_ self.RevocationStore = (*revocationBridge)(nil)
	_ self.TombstoneStore  = (*tombstoneBridge)(nil)
	_ self.RetentionStore  = (*retentionBridge)(nil)
	_ self.PartitionLister = (*retentionBridge)(nil)
	_ self.LeaseTracker    = (*leaseBridge)(nil)
	_ self.QuarantineStore = (*quarantineBridge)(nil)
)

type bridgeIntentMeta struct {
	Schema            int           `json:"schema"`
	Subject           self.Subject  `json:"subject"`
	Partition         string        `json:"partition"`
	OperationID       string        `json:"operationId"`
	GenerationID      string        `json:"generationId"`
	PublicationDigest self.Digest   `json:"publicationDigest"`
	ManifestDigest    self.Digest   `json:"manifestDigest"`
	InstanceID        string        `json:"instanceId"`
	ObjectDigests     []self.Digest `json:"objectDigests"`
}

type bridgeRevMeta struct {
	Revision self.Uint64Str `json:"revision"`
	Reason   string         `json:"reason,omitempty"`
}

type bridgeTombMeta struct {
	Kind         self.TombstoneKind `json:"kind"`
	GenerationID string             `json:"generationId,omitempty"`
	TargetDigest self.Digest        `json:"targetDigest,omitempty"`
	SourceID     string             `json:"sourceId,omitempty"`
	CreatedAt    time.Time          `json:"createdAt,omitempty"`
	RetainUntil  time.Time          `json:"retainUntil"`
	Reason       string             `json:"reason,omitempty"`
}

type bridgeLeaseMeta struct {
	HolderID     string    `json:"holderId"`
	GenerationID string    `json:"generationId"`
	AcquiredAt   time.Time `json:"acquiredAt"`
}

type bridgeQuarantineEntry struct {
	Record          self.QuarantineRecord `json:"record"`
	MirroredToStore bool                  `json:"mirroredToStore,omitempty"`
}

type storeSharedBridgeState struct {
	intentMu    sync.RWMutex
	mu          sync.Mutex
	memMeta     map[string]map[string]bridgeIntentMeta
	retained    map[string]map[string]self.RetainedGeneration
	revMeta     map[string]bridgeRevMeta
	tombMeta    map[string]bridgeTombMeta
	leaseHolder map[string]bridgeLeaseMeta
	quarantines map[string][]bridgeQuarantineEntry
}

var sharedStoreBridgeStates sync.Map // map[weak.Pointer[Store]]*storeSharedBridgeState

func deleteSharedStoreBridgeState(key weak.Pointer[Store]) {
	sharedStoreBridgeStates.Delete(key)
}

func getSharedStoreBridgeState(s *Store) *storeSharedBridgeState {
	key := weak.Make(s)
	if v, ok := sharedStoreBridgeStates.Load(key); ok {
		runtime.KeepAlive(s)
		return v.(*storeSharedBridgeState)
	}
	fresh := &storeSharedBridgeState{}
	if s.inMemory {
		fresh.memMeta = make(map[string]map[string]bridgeIntentMeta)
		fresh.retained = make(map[string]map[string]self.RetainedGeneration)
		fresh.revMeta = make(map[string]bridgeRevMeta)
		fresh.tombMeta = make(map[string]bridgeTombMeta)
		fresh.leaseHolder = make(map[string]bridgeLeaseMeta)
		fresh.quarantines = make(map[string][]bridgeQuarantineEntry)
	}
	actual, loaded := sharedStoreBridgeStates.LoadOrStore(key, fresh)
	if !loaded {
		runtime.AddCleanup(s, deleteSharedStoreBridgeState, key)
	}
	runtime.KeepAlive(s)
	return actual.(*storeSharedBridgeState)
}

type storeBridge struct {
	store *Store
	state *storeSharedBridgeState
}

func newStoreBridge(s *Store) (*storeBridge, error) {
	b := &storeBridge{
		store: s,
	}
	if !s.inMemory {
		if err := b.initBridgeDisk(); err != nil {
			return nil, err
		}
	}
	b.state = getSharedStoreBridgeState(s)
	return b, nil
}

func (s *Store) checkOpen() error {
	if s == nil {
		return unavailableErr("store closed", ErrClosed)
	}
	s.mu.Lock()
	err := s.checkOpenLocked()
	s.mu.Unlock()
	return err
}

func (b *storeBridge) bridgeDir(parts ...string) string {
	all := append([]string{b.store.root, dirBridge}, parts...)
	return filepath.Join(all...)
}

func (b *storeBridge) initBridgeDisk() error {
	root := b.store.root
	for _, sub := range []string{dirBridgeIntents, dirBridgeRetention, dirBridgeQuarantines} {
		d := b.bridgeDir(sub)
		if err := ensureSafeDir(root, d); err != nil {
			return err
		}
		if _, err := sweepTempEntriesInDir(root, d); err != nil {
			return err
		}
		if entries, err := os.ReadDir(d); err == nil {
			for _, e := range entries {
				subPath := filepath.Join(d, e.Name())
				info, lerr := os.Lstat(subPath)
				if lerr != nil {
					continue
				}
				if info.Mode()&os.ModeSymlink != 0 {
					return corruptErr("symlink rejected in bridge directory "+subPath, ErrSymlink)
				}
				if info.IsDir() {
					if _, err := sweepTempEntriesInDir(root, subPath); err != nil {
						return err
					}
				}
			}
		}
	}
	_, err := sweepTempEntriesInDir(root, b.bridgeDir())
	return err
}

func (b *storeBridge) checkReady(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return unavailableErr("operation cancelled", err)
	}
	return b.store.checkOpen()
}

func (b *storeBridge) checkScope(ctx context.Context, subject self.Subject, partition string, reqPart bool, extraField, extraID string) (string, error) {
	if err := b.checkReady(ctx); err != nil {
		return "", err
	}
	if err := subject.Validate(); err != nil {
		return "", err
	}
	if reqPart || partition != "" {
		if err := validateBoundedID("partition", partition); err != nil {
			return "", err
		}
	}
	if extraField != "" {
		if err := validateBoundedID(extraField, extraID); err != nil {
			return "", err
		}
	}
	if partition == "" {
		return "", nil
	}
	return partitionKeyHex(subject, partition), nil
}

func scopedMetaKey(subject self.Subject, partition, id string) string {
	return subject.Key() + "\x00" + partition + "\x00" + id
}

func (b *storeBridge) writeBridgeJSON(target string, v any) error {
	raw, err := marshalDeterministicJSON(v)
	if err != nil {
		return err
	}
	outcome, rerr := atomicReplaceBytes(b.store.root, b.store.durableFS, target, raw, nil)
	if rerr != nil {
		if outcome == durable.OutcomeDurabilityUnknown {
			return uncertainErr("bridge metadata directory sync uncertain", durable.ErrDurabilityUnknown, self.ErrOutcomeUncertain, rerr)
		}
		return rerr
	}
	return nil
}

func loadBridgeMapLocked[V any](b *storeBridge, mem map[string]V, fileName, label string) (map[string]V, error) {
	if b.store.inMemory {
		cp := make(map[string]V, len(mem))
		for k, v := range mem {
			cp[k] = v
		}
		return cp, nil
	}
	var m map[string]V
	found, err := decodeStrictJSONFile(b.store.root, b.bridgeDir(fileName), &m)
	if err != nil {
		if found {
			return nil, corruptErr("corrupt "+label+" metadata sidecar", self.ErrCorrupt, err)
		}
		return nil, err
	}
	if m == nil {
		m = make(map[string]V)
	}
	return m, nil
}

func saveBridgeMapLocked[V any](b *storeBridge, mem *map[string]V, next map[string]V, fileName string) error {
	if !b.store.inMemory {
		return b.writeBridgeJSON(b.bridgeDir(fileName), next)
	}
	*mem = next
	return nil
}

// -----------------------------------------------------------------------------
// IntentStore bridge
// -----------------------------------------------------------------------------

type intentBridge struct{ b *storeBridge }

func (a *intentBridge) PutIntent(ctx context.Context, intent self.PublicationIntent) error {
	if err := a.b.checkReady(ctx); err != nil {
		return err
	}
	if err := intent.Validate(); err != nil {
		return err
	}
	partKey := partitionKeyHex(intent.Subject, intent.Partition)
	lsIntent := toLocalstoreIntent(intent)
	meta := bridgeIntentMeta{
		Schema:            self.SchemaVersion,
		Subject:           intent.Subject,
		Partition:         intent.Partition,
		OperationID:       intent.OperationID,
		GenerationID:      intent.GenerationID,
		PublicationDigest: intent.PublicationDigest,
		ManifestDigest:    intent.ManifestDigest,
		InstanceID:        intent.InstanceID,
		ObjectDigests:     slices.Clone(intent.ObjectDigests),
	}

	a.b.state.intentMu.Lock()
	defer a.b.state.intentMu.Unlock()

	existing, exists, hasMeta, err := a.getFullIntentLocked(intent.Subject, intent.Partition, partKey, intent.OperationID)
	if err != nil {
		return err
	}
	if exists {
		if !existing.SameBinding(intent) {
			return conflictErr(fmt.Sprintf("operationId %q already bound to different cut, candidate, manifest, or publication digest", intent.OperationID), ErrIntentConflict)
		}
		if existing.State == self.IntentCommitted && intent.State != self.IntentCommitted {
			return nil
		}
		// Preserve immutable sidecar metadata on transitions; only backfill when absent.
		if !hasMeta {
			if err := a.b.saveIntentMetaLocked(partKey, meta); err != nil {
				return err
			}
		}
		_, err := a.b.store.tryTransitionExistingIntent(partKey, lsIntent, true)
		return err
	}

	if intent.State == self.IntentPending {
		// Materialize and verify the generation manifest in localstore before recording the intent
		// so HookBeforeManifestFlush / HookAfterManifestFlush run at the manifest step.
		rawGen, err := a.b.store.Get(ctx, intent.ManifestDigest)
		if err != nil {
			return err
		}
		var gen self.Generation
		if err := self.DecodeStrictJSON(rawGen, &gen); err != nil {
			return corruptErr("decode staged generation manifest", self.ErrCorrupt, err)
		}
		if err := gen.Validate(); err != nil {
			return err
		}
		if !gen.Subject.Equal(intent.Subject) || gen.Partition != intent.Partition ||
			gen.GenerationID != intent.GenerationID || gen.Sequence != intent.Sequence ||
			gen.ParentID != intent.ExpectedParentID || gen.LogicalDigest != intent.LogicalDigest ||
			gen.PublicationOperation != intent.OperationID {
			return conflictErr("staged manifest disagrees with publication intent", self.ErrConflict)
		}
		if err := a.b.store.SaveGeneration(ctx, gen); err != nil {
			return err
		}
	}

	if err := a.b.saveIntentMetaLocked(partKey, meta); err != nil {
		return err
	}

	if intent.State == self.IntentPending {
		err = a.b.store.RecordIntent(ctx, lsIntent)
	} else {
		_, err = a.b.store.tryTransitionExistingIntent(partKey, lsIntent, false)
	}
	if err != nil && !errors.Is(err, durable.ErrDurabilityUnknown) && !errors.Is(err, self.ErrOutcomeUncertain) &&
		!a.b.store.hasScopedIntent(partKey, intent.OperationID) {
		a.b.removeIntentMetaLocked(partKey, intent.OperationID)
	}
	return err
}

func (a *intentBridge) getFullIntentLocked(subject self.Subject, partition, partKey, operationID string) (self.PublicationIntent, bool, bool, error) {
	lsIntent, genFallback, corruptErrFound, found := a.b.store.getScopedIntent(subject, partition, partKey, operationID)
	if corruptErrFound != nil {
		return self.PublicationIntent{}, false, false, corruptErrFound
	}
	if !found {
		return self.PublicationIntent{}, false, false, nil
	}

	meta, hasMeta, merr := a.b.loadIntentMetaLocked(subject, partition, partKey, operationID)
	if merr != nil {
		return self.PublicationIntent{}, false, false, merr
	}
	out, err := convertLocalstoreIntent(lsIntent, meta, hasMeta, genFallback)
	if err != nil {
		return self.PublicationIntent{}, false, false, err
	}
	return out, true, hasMeta, nil
}

func (a *intentBridge) GetIntent(ctx context.Context, subject self.Subject, partition, operationID string) (self.PublicationIntent, bool, error) {
	partKey, err := a.b.checkScope(ctx, subject, partition, true, "operationId", operationID)
	if err != nil {
		return self.PublicationIntent{}, false, err
	}

	a.b.state.intentMu.RLock()
	defer a.b.state.intentMu.RUnlock()

	out, found, _, err := a.getFullIntentLocked(subject, partition, partKey, operationID)
	if err != nil || !found {
		return self.PublicationIntent{}, false, err
	}
	return out, true, nil
}

func (a *intentBridge) ListIntents(ctx context.Context, subject self.Subject, partition string) ([]self.PublicationIntent, error) {
	partKey, err := a.b.checkScope(ctx, subject, partition, true, "", "")
	if err != nil {
		return nil, err
	}

	a.b.state.intentMu.RLock()
	defer a.b.state.intentMu.RUnlock()

	list, gensByID, err := a.b.store.listScopedIntents(subject, partition, partKey)
	if err != nil {
		return nil, err
	}

	out := make([]self.PublicationIntent, 0, len(list))
	for _, lsIntent := range list {
		meta, hasMeta, merr := a.b.loadIntentMetaLocked(subject, partition, partKey, lsIntent.OperationID)
		if merr != nil {
			return nil, merr
		}
		var gf *self.Generation
		if g, ok := gensByID[lsIntent.CandidateGenerationID]; ok {
			cp := g
			gf = &cp
		}
		conv, cerr := convertLocalstoreIntent(lsIntent, meta, hasMeta, gf)
		if cerr != nil {
			return nil, cerr
		}
		out = append(out, conv)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].OperationID < out[j].OperationID
	})
	return out, nil
}

func (b *storeBridge) saveIntentMetaLocked(partKey string, meta bridgeIntentMeta) error {
	if !b.store.inMemory {
		target := b.bridgeDir(dirBridgeIntents, partKey, safeIDHash("intent", meta.OperationID)+".json")
		if err := b.writeBridgeJSON(target, meta); err != nil {
			if errors.Is(err, durable.ErrDurabilityUnknown) || errors.Is(err, self.ErrOutcomeUncertain) {
				b.store.recordBridgeQuarantineEntry(QuarantineEntry{
					ID:           "q-intmeta-" + partKey[:12] + "-" + meta.OperationID,
					Kind:         QuarantineUncertainDirSync,
					Subject:      subjectPtr(meta.Subject),
					Partition:    meta.Partition,
					PartitionKey: partKey,
					GenerationID: meta.GenerationID,
					OperationID:  meta.OperationID,
					Target:       target,
					Phase:        string(durable.PhaseSyncDir),
					Reason:       err.Error(),
					DetectedAt:   b.store.clock().UTC(),
				})
			}
			return err
		}
		return nil
	}
	if b.state.memMeta[partKey] == nil {
		b.state.memMeta[partKey] = make(map[string]bridgeIntentMeta)
	}
	b.state.memMeta[partKey][meta.OperationID] = meta
	return nil
}

func (b *storeBridge) removeIntentMetaLocked(partKey, opID string) {
	if !b.store.inMemory {
		target := b.bridgeDir(dirBridgeIntents, partKey, safeIDHash("intent", opID)+".json")
		_ = os.Remove(target)
		return
	}
	if byOp := b.state.memMeta[partKey]; byOp != nil {
		delete(byOp, opID)
		if len(byOp) == 0 {
			delete(b.state.memMeta, partKey)
		}
	}
}

func validateIntentMetaScope(meta bridgeIntentMeta, subject self.Subject, partition, opID string) error {
	if meta.Schema != self.SchemaVersion || !meta.Subject.Equal(subject) || meta.Partition != partition || meta.OperationID != opID {
		return corruptErr("intent metadata sidecar scope mismatch", self.ErrCorrupt)
	}
	if err := validateBoundedID("generationId", meta.GenerationID); err != nil {
		return corruptErr("intent metadata sidecar invalid generationId", self.ErrCorrupt, err)
	}
	if err := validateBoundedID("instanceId", meta.InstanceID); err != nil {
		return corruptErr("intent metadata sidecar invalid instanceId", self.ErrCorrupt, err)
	}
	if err := meta.PublicationDigest.Validate(); err != nil {
		return corruptErr("intent metadata sidecar invalid publicationDigest", self.ErrCorrupt, err)
	}
	if err := meta.ManifestDigest.Validate(); err != nil {
		return corruptErr("intent metadata sidecar invalid manifestDigest", self.ErrCorrupt, err)
	}
	for _, d := range meta.ObjectDigests {
		if err := d.Validate(); err != nil {
			return corruptErr("intent metadata sidecar invalid objectDigest", self.ErrCorrupt, err)
		}
	}
	return nil
}

func (b *storeBridge) loadIntentMetaLocked(subject self.Subject, partition, partKey, opID string) (bridgeIntentMeta, bool, error) {
	if b.store.inMemory {
		if byOp := b.state.memMeta[partKey]; byOp != nil {
			m, ok := byOp[opID]
			if !ok {
				return bridgeIntentMeta{}, false, nil
			}
			if err := validateIntentMetaScope(m, subject, partition, opID); err != nil {
				return bridgeIntentMeta{}, false, err
			}
			return m, true, nil
		}
		return bridgeIntentMeta{}, false, nil
	}
	target := b.bridgeDir(dirBridgeIntents, partKey, safeIDHash("intent", opID)+".json")
	var meta bridgeIntentMeta
	found, err := decodeStrictJSONFile(b.store.root, target, &meta)
	if err != nil {
		if found {
			return bridgeIntentMeta{}, false, corruptErr("corrupt intent metadata sidecar", self.ErrCorrupt, err)
		}
		return bridgeIntentMeta{}, false, err
	}
	if !found {
		return bridgeIntentMeta{}, false, nil
	}
	if err := validateIntentMetaScope(meta, subject, partition, opID); err != nil {
		return bridgeIntentMeta{}, false, err
	}
	return meta, true, nil
}

func (s *Store) hasScopedIntent(partKey, operationID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	byOp := s.intents[partKey]
	if byOp == nil {
		return false
	}
	_, ok := byOp[operationID]
	return ok
}

func (s *Store) tryTransitionExistingIntent(partKey string, lsIntent PublicationIntent, onlyIfExists bool) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return false, err
	}
	var existing PublicationIntent
	var ok bool
	if byOp := s.intents[partKey]; byOp != nil {
		existing, ok = byOp[lsIntent.OperationID]
	}
	if !ok {
		if onlyIfExists {
			return false, nil
		}
		return true, s.saveIntentLocked(lsIntent)
	}
	if !existing.SameBinding(lsIntent) {
		return true, conflictErr(fmt.Sprintf("operationId %q already bound to different cut or candidate", lsIntent.OperationID), ErrIntentConflict)
	}
	// Preserve durable commit proof intact (never downgrade IntentCommitted).
	if existing.Status == IntentCommitted && lsIntent.Status != IntentCommitted {
		return true, nil
	}
	if existing.Status == lsIntent.Status &&
		((existing.CommittedHead == nil && lsIntent.CommittedHead == nil) ||
			(existing.CommittedHead != nil && lsIntent.CommittedHead != nil && *existing.CommittedHead == *lsIntent.CommittedHead)) &&
		existing.Reason == lsIntent.Reason {
		return true, nil
	}
	existing.Status = lsIntent.Status
	if existing.CommittedHead == nil && lsIntent.CommittedHead != nil {
		cp := *lsIntent.CommittedHead
		existing.CommittedHead = &cp
	}
	existing.Reason = lsIntent.Reason
	existing.UpdatedAt = lsIntent.UpdatedAt
	return true, s.saveIntentLocked(existing)
}

func (s *Store) getScopedIntent(subject self.Subject, partition, partKey, operationID string) (PublicationIntent, *self.Generation, error, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return PublicationIntent{}, nil, err, false
	}
	target := s.intentPath(partKey, operationID)
	for _, q := range s.quarantine.Entries {
		if q.Kind == QuarantineCorruptIntent && s.quarantineEntryAppliesToPartitionLocked(q, subject, partition, partKey) && (q.Target == "" || q.Target == target) {
			return PublicationIntent{}, nil, corruptErr("publication intent corrupt on disk: "+safeQuarantineReason(q, subject), ErrQuarantined, self.ErrCorrupt), false
		}
	}
	byOp := s.intents[partKey]
	if byOp == nil {
		return PublicationIntent{}, nil, nil, false
	}
	in, ok := byOp[operationID]
	if !ok {
		return PublicationIntent{}, nil, nil, false
	}
	if !in.Subject.Equal(subject) || in.Partition != partition || in.OperationID != operationID {
		return PublicationIntent{}, nil, corruptErr("intent scope or operationId mismatch", self.ErrCorrupt), false
	}
	var gf *self.Generation
	if gens := s.generations[partKey]; gens != nil {
		if g, gok := gens[in.CandidateGenerationID]; gok {
			cp := g.Clone()
			gf = &cp
		}
	}
	return in.Clone(), gf, nil, true
}

func (s *Store) listScopedIntents(subject self.Subject, partition, partKey string) ([]PublicationIntent, map[string]self.Generation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return nil, nil, err
	}
	for _, q := range s.quarantine.Entries {
		if q.Kind == QuarantineCorruptIntent && s.quarantineEntryAppliesToPartitionLocked(q, subject, partition, partKey) {
			return nil, nil, corruptErr("publication intent corrupt on disk: "+safeQuarantineReason(q, subject), ErrQuarantined, self.ErrCorrupt)
		}
	}
	byOp := s.intents[partKey]
	out := make([]PublicationIntent, 0, len(byOp))
	for _, in := range byOp {
		if !in.Subject.Equal(subject) || in.Partition != partition {
			return nil, nil, corruptErr("foreign-scope intent detected in partition index", self.ErrCorrupt)
		}
		out = append(out, in.Clone())
	}
	gensCopy := make(map[string]self.Generation)
	for gid, g := range s.generations[partKey] {
		gensCopy[gid] = g.Clone()
	}
	return out, gensCopy, nil
}

func toLocalstoreIntent(in self.PublicationIntent) PublicationIntent {
	var headCopy *self.HeadValue
	if in.CommittedHead != nil {
		cp := *in.CommittedHead
		headCopy = &cp
	}
	return PublicationIntent{
		Schema:                 in.Schema,
		OperationID:            in.OperationID,
		Subject:                in.Subject,
		Partition:              in.Partition,
		ExpectedParentID:       in.ExpectedParentID,
		ExpectedSequence:       in.ExpectedSequence,
		CandidateGenerationID:  in.GenerationID,
		CandidateSequence:      in.Sequence,
		CandidateLogicalDigest: in.LogicalDigest,
		CutDigest:              in.CutDigest,
		OwnerEpoch:             in.OwnerEpoch,
		Status:                 IntentStatus(in.State),
		CommittedHead:          headCopy,
		Reason:                 in.Reason,
		CreatedAt:              in.CreatedAt.UTC(),
		UpdatedAt:              in.UpdatedAt.UTC(),
	}
}

func convertLocalstoreIntent(in PublicationIntent, meta bridgeIntentMeta, hasMeta bool, genFallback *self.Generation) (self.PublicationIntent, error) {
	var (
		pubDig  self.Digest
		manDig  self.Digest
		instID  string
		objDigs []self.Digest
	)
	if hasMeta {
		if meta.GenerationID != in.CandidateGenerationID {
			return self.PublicationIntent{}, corruptErr("intent metadata generationId mismatch", self.ErrCorrupt)
		}
		pubDig = meta.PublicationDigest
		manDig = meta.ManifestDigest
		instID = meta.InstanceID
		objDigs = slices.Clone(meta.ObjectDigests)
	} else if genFallback != nil {
		_, computedPub, err := self.ComputeGenerationPublicationIdentity(*genFallback)
		if err != nil {
			return self.PublicationIntent{}, err
		}
		canon, err := self.CanonicalJSON(genFallback)
		if err != nil {
			return self.PublicationIntent{}, err
		}
		manDig = self.DigestBytes(canon)
		pubDig = computedPub
		instID = "localstore"
		objDigs = []self.Digest{manDig}
		if genFallback.SourceIndexRef.Digest != "" {
			objDigs = append(objDigs, genFallback.SourceIndexRef.Digest)
		}
		for _, f := range genFallback.Facets {
			objDigs = append(objDigs, f.ObjectRef.Digest)
		}
	} else {
		return self.PublicationIntent{}, corruptErr("intent missing manifest/publication metadata", self.ErrCorrupt)
	}
	if objDigs == nil {
		objDigs = []self.Digest{}
	}
	var headCopy *self.HeadValue
	if in.CommittedHead != nil {
		cp := *in.CommittedHead
		headCopy = &cp
	}
	return self.PublicationIntent{
		Schema:            in.Schema,
		OperationID:       in.OperationID,
		Subject:           in.Subject,
		Partition:         in.Partition,
		ExpectedParentID:  in.ExpectedParentID,
		ExpectedSequence:  in.ExpectedSequence,
		GenerationID:      in.CandidateGenerationID,
		Sequence:          in.CandidateSequence,
		LogicalDigest:     in.CandidateLogicalDigest,
		PublicationDigest: pubDig,
		CutDigest:         in.CutDigest,
		ManifestDigest:    manDig,
		OwnerEpoch:        in.OwnerEpoch,
		InstanceID:        instID,
		State:             self.IntentState(in.Status),
		CommittedHead:     headCopy,
		ObjectDigests:     objDigs,
		CreatedAt:         in.CreatedAt.UTC(),
		UpdatedAt:         in.UpdatedAt.UTC(),
		Reason:            in.Reason,
	}, nil
}

// -----------------------------------------------------------------------------
// RevocationStore bridge
// -----------------------------------------------------------------------------

type revocationBridge struct{ b *storeBridge }

func (a *revocationBridge) PutRevocation(ctx context.Context, rec self.RevocationRecord) error {
	if err := a.b.checkReady(ctx); err != nil {
		return err
	}
	if err := rec.Validate(); err != nil {
		return err
	}
	reason := rec.Reason
	if strings.TrimSpace(reason) == "" {
		reason = "revoked"
	}
	key := scopedMetaKey(rec.Subject, rec.Partition, rec.ID)

	a.b.state.mu.Lock()
	defer a.b.state.mu.Unlock()
	revMap, err := loadBridgeMapLocked(a.b, a.b.state.revMeta, fileBridgeRevMeta, "revocation")
	if err != nil {
		return err
	}
	hasNative, err := a.b.store.hasScopedRevocation(rec.Subject, rec.Partition, rec.ID)
	if err != nil {
		return err
	}
	if hasNative {
		if prev, exists := revMap[key]; exists && prev.Revision != rec.Revision {
			return conflictErr(fmt.Sprintf("conflicting revision for revocation id %q", rec.ID))
		}
	}

	_, err = a.b.store.RecordRevocation(ctx, RevocationRecord{
		Schema:      rec.Schema,
		ID:          rec.ID,
		Watermark:   rec.Revision,
		Subject:     rec.Subject,
		Partition:   rec.Partition,
		SourceID:    rec.SourceID,
		RecordKey:   rec.RecordID,
		AccessLabel: rec.LabelRef,
		Reason:      reason,
		RevokedAt:   rec.RevokedAt.UTC(),
	})
	if err != nil {
		return err
	}
	if hasNative {
		if _, exists := revMap[key]; exists {
			return nil
		}
	}
	revMap[key] = bridgeRevMeta{Revision: rec.Revision, Reason: rec.Reason}
	return saveBridgeMapLocked(a.b, &a.b.state.revMeta, revMap, fileBridgeRevMeta)
}

func (s *Store) hasScopedRevocation(subject self.Subject, partition, id string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return false, err
	}
	for _, r := range s.revocations {
		if r.ID == id && r.Subject.Equal(subject) && r.Partition == partition {
			return true, nil
		}
	}
	return false, nil
}

func (a *revocationBridge) ListRevocations(ctx context.Context, subject self.Subject, partition string) ([]self.RevocationRecord, error) {
	if _, err := a.b.checkScope(ctx, subject, partition, false, "", ""); err != nil {
		return nil, err
	}
	a.b.state.mu.Lock()
	recs, _, err := a.b.store.Revocations(ctx, subject, partition)
	if err != nil {
		a.b.state.mu.Unlock()
		return nil, err
	}
	revMap, merr := loadBridgeMapLocked(a.b, a.b.state.revMeta, fileBridgeRevMeta, "revocation")
	a.b.state.mu.Unlock()
	if merr != nil {
		return nil, merr
	}
	out := make([]self.RevocationRecord, 0, len(recs))
	for _, r := range recs {
		if !r.Subject.Equal(subject) {
			continue
		}
		if partition == "" && r.Partition != "" {
			continue
		}
		if partition != "" && r.Partition != "" && r.Partition != partition {
			continue
		}
		rev := r.Watermark
		if rev == 0 {
			rev = 1
		}
		reason := r.Reason
		if m, ok := revMap[scopedMetaKey(r.Subject, r.Partition, r.ID)]; ok {
			if m.Revision > 0 {
				rev = m.Revision
			}
			reason = m.Reason
		}
		out = append(out, self.RevocationRecord{
			Schema:    r.Schema,
			ID:        r.ID,
			Subject:   r.Subject,
			Partition: r.Partition,
			SourceID:  r.SourceID,
			RecordID:  r.RecordKey,
			LabelRef:  r.AccessLabel,
			Revision:  rev,
			RevokedAt: r.RevokedAt.UTC(),
			Reason:    reason,
		})
	}
	return out, nil
}

func (a *revocationBridge) RevocationWatermark(ctx context.Context, subject self.Subject, partition string) (string, error) {
	recs, err := a.ListRevocations(ctx, subject, partition)
	if err != nil {
		return "", err
	}
	return self.ComputeRevocationWatermark(recs)
}

// -----------------------------------------------------------------------------
// TombstoneStore bridge
// -----------------------------------------------------------------------------

type tombstoneBridge struct{ b *storeBridge }

func (a *tombstoneBridge) PutTombstone(ctx context.Context, rec self.TombstoneRecord) error {
	if err := a.b.checkReady(ctx); err != nil {
		return err
	}
	if err := rec.Validate(); err != nil {
		return err
	}
	lsKind := TombstoneKind(rec.Kind)
	if rec.Kind == self.TombstoneSource {
		lsKind = TombstoneOptionalData
	}
	reason := rec.Reason
	if strings.TrimSpace(reason) == "" {
		reason = "tombstoned"
	}
	exp := rec.RetainUntil.UTC()
	lsTomb := Tombstone{
		Schema:       rec.Schema,
		ID:           rec.ID,
		Kind:         lsKind,
		Subject:      rec.Subject,
		Partition:    rec.Partition,
		GenerationID: rec.GenerationID,
		TargetDigest: rec.TargetDigest,
		SourceID:     rec.SourceID,
		MaxSequence:  rec.MaxSequence,
		Reason:       reason,
		CreatedAt:    rec.CreatedAt.UTC(),
		ExpiresAt:    &exp,
	}

	key := scopedMetaKey(rec.Subject, rec.Partition, rec.ID)
	a.b.state.mu.Lock()
	defer a.b.state.mu.Unlock()
	tm, err := loadBridgeMapLocked(a.b, a.b.state.tombMeta, fileBridgeTombMeta, "tombstone")
	if err != nil {
		return err
	}
	existing, hasNative, err := a.b.store.getScopedTombstone(rec.Subject, rec.Partition, rec.ID)
	if err != nil {
		return err
	}
	if hasNative {
		if prev, exists := tm[key]; exists && tombstoneMetaCompatible(existing, prev) && prev.Kind != "" && prev.Kind != rec.Kind {
			return conflictErr(fmt.Sprintf("conflicting kind for tombstone id %q", rec.ID))
		}
	}
	if err := a.b.store.AddTombstone(ctx, lsTomb); err != nil {
		return err
	}
	if hasNative {
		if prev, exists := tm[key]; exists && tombstoneMetaCompatible(existing, prev) {
			return nil
		}
		var retain time.Time
		if existing.ExpiresAt != nil {
			retain = existing.ExpiresAt.UTC()
		}
		lsTomb = existing
		exp = retain
	}
	tm[key] = bridgeTombMeta{
		Kind:         rec.Kind,
		GenerationID: lsTomb.GenerationID,
		TargetDigest: lsTomb.TargetDigest,
		SourceID:     lsTomb.SourceID,
		CreatedAt:    lsTomb.CreatedAt.UTC(),
		RetainUntil:  exp,
		Reason:       rec.Reason,
	}
	return saveBridgeMapLocked(a.b, &a.b.state.tombMeta, tm, fileBridgeTombMeta)
}

func (s *Store) getScopedTombstone(subject self.Subject, partition, id string) (Tombstone, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return Tombstone{}, false, err
	}
	for _, t := range s.tombstones {
		if t.ID == id && t.Subject.Equal(subject) && t.Partition == partition {
			return t.Clone(), true, nil
		}
	}
	return Tombstone{}, false, nil
}

func tombstoneMetaCompatible(t Tombstone, meta bridgeTombMeta) bool {
	if meta.Kind != "" && string(meta.Kind) != string(t.Kind) {
		if !(meta.Kind == self.TombstoneSource && t.SourceID != "" && (t.Kind == TombstoneOptionalData || t.Kind == TombstoneRevocation)) {
			return false
		}
	}
	if meta.GenerationID != t.GenerationID || meta.TargetDigest != t.TargetDigest || meta.SourceID != t.SourceID {
		return false
	}
	if !meta.CreatedAt.IsZero() && !meta.CreatedAt.UTC().Equal(t.CreatedAt.UTC()) {
		return false
	}
	if t.ExpiresAt != nil {
		return !meta.RetainUntil.IsZero() && meta.RetainUntil.UTC().Equal(t.ExpiresAt.UTC())
	}
	return meta.RetainUntil.IsZero()
}

func (a *tombstoneBridge) ListTombstones(ctx context.Context, subject self.Subject, partition string) ([]self.TombstoneRecord, error) {
	if _, err := a.b.checkScope(ctx, subject, partition, false, "", ""); err != nil {
		return nil, err
	}
	a.b.state.mu.Lock()
	all, err := a.b.store.Tombstones(ctx)
	if err != nil {
		a.b.state.mu.Unlock()
		return nil, err
	}
	tm, merr := loadBridgeMapLocked(a.b, a.b.state.tombMeta, fileBridgeTombMeta, "tombstone")
	a.b.state.mu.Unlock()
	if merr != nil {
		return nil, merr
	}

	var out []self.TombstoneRecord
	for _, t := range all {
		if !t.Subject.Equal(subject) {
			continue
		}
		if partition != "" && t.Partition != "" && t.Partition != partition {
			continue
		}
		if partition == "" && t.Partition != "" {
			continue
		}
		kind := self.TombstoneKind(t.Kind)
		if kind == self.TombstoneKind(TombstoneRevocation) {
			kind = self.TombstoneSource
		}
		reason := t.Reason
		retainUntil := t.CreatedAt.UTC()
		if t.ExpiresAt != nil {
			retainUntil = t.ExpiresAt.UTC()
		}
		if meta, ok := tm[scopedMetaKey(t.Subject, t.Partition, t.ID)]; ok && tombstoneMetaCompatible(t, meta) {
			if meta.Kind != "" {
				kind = meta.Kind
			}
			if !meta.RetainUntil.IsZero() {
				retainUntil = meta.RetainUntil.UTC()
			}
			reason = meta.Reason
		}
		if retainUntil.Before(t.CreatedAt.UTC()) {
			retainUntil = t.CreatedAt.UTC()
		}
		out = append(out, self.TombstoneRecord{
			Schema:       t.Schema,
			ID:           t.ID,
			Kind:         kind,
			Subject:      t.Subject,
			Partition:    t.Partition,
			GenerationID: t.GenerationID,
			TargetDigest: t.TargetDigest,
			SourceID:     t.SourceID,
			MaxSequence:  t.MaxSequence,
			CreatedAt:    t.CreatedAt.UTC(),
			RetainUntil:  retainUntil,
			Reason:       reason,
		})
	}
	return out, nil
}

func (a *tombstoneBridge) DeleteTombstone(ctx context.Context, subject self.Subject, partition, id string) error {
	if _, err := a.b.checkScope(ctx, subject, partition, false, "tombstoneId", id); err != nil {
		return err
	}
	a.b.state.mu.Lock()
	defer a.b.state.mu.Unlock()
	tm, merr := loadBridgeMapLocked(a.b, a.b.state.tombMeta, fileBridgeTombMeta, "tombstone")
	if merr != nil {
		return merr
	}
	deletedKeys, err := a.b.store.deleteScopedTombstone(subject, partition, id)
	if err != nil {
		return err
	}
	keysToDelete := deletedKeys
	if len(keysToDelete) == 0 {
		k := scopedMetaKey(subject, partition, id)
		if _, exists := tm[k]; exists {
			keysToDelete = append(keysToDelete, k)
		}
	}
	if len(keysToDelete) > 0 {
		changed := false
		for _, k := range keysToDelete {
			if _, exists := tm[k]; exists {
				delete(tm, k)
				changed = true
			}
		}
		if changed {
			if err := saveBridgeMapLocked(a.b, &a.b.state.tombMeta, tm, fileBridgeTombMeta); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Store) deleteScopedTombstone(subject self.Subject, partition, id string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return nil, err
	}
	var deletedKeys []string
	next := make([]Tombstone, 0, len(s.tombstones))
	for _, t := range s.tombstones {
		if t.ID == id && t.Subject.Equal(subject) && t.Partition == partition {
			deletedKeys = append(deletedKeys, scopedMetaKey(t.Subject, t.Partition, t.ID))
			continue
		}
		next = append(next, t)
	}
	if len(deletedKeys) == 0 {
		return nil, nil
	}
	if err := s.persistTombstonesLocked(next); err != nil {
		return nil, err
	}
	s.tombstones = next
	return deletedKeys, nil
}

// -----------------------------------------------------------------------------
// RetentionStore + PartitionLister bridge
// -----------------------------------------------------------------------------

type retentionBridge struct{ b *storeBridge }

func (a *retentionBridge) RecordGeneration(ctx context.Context, rec self.RetainedGeneration) error {
	if err := a.b.checkReady(ctx); err != nil {
		return err
	}
	if err := rec.Validate(); err != nil {
		return err
	}
	partKey := partitionKeyHex(rec.Subject, rec.Partition)

	a.b.state.mu.Lock()
	defer a.b.state.mu.Unlock()

	if existing, ok, err := a.loadRetainedFileLocked(rec.Subject, rec.Partition, partKey, rec.GenerationID); err != nil {
		return err
	} else if ok {
		if retainedIdentityMatches(existing, rec) {
			return nil
		}
		return conflictErr(fmt.Sprintf("retained generation %q already recorded with different identity", rec.GenerationID))
	}
	cp := rec.Clone()
	if !a.b.store.inMemory {
		target := a.b.bridgeDir(dirBridgeRetention, partKey, safeIDHash("gen", rec.GenerationID)+".json")
		if err := a.b.writeBridgeJSON(target, cp); err != nil {
			if errors.Is(err, durable.ErrDurabilityUnknown) || errors.Is(err, self.ErrOutcomeUncertain) {
				a.b.store.recordBridgeQuarantineEntry(QuarantineEntry{
					ID:           "q-retdir-" + partKey[:12] + "-" + rec.GenerationID,
					Kind:         QuarantineUncertainDirSync,
					Subject:      subjectPtr(rec.Subject),
					Partition:    rec.Partition,
					PartitionKey: partKey,
					GenerationID: rec.GenerationID,
					Target:       target,
					Phase:        string(durable.PhaseSyncDir),
					Reason:       err.Error(),
					DetectedAt:   a.b.store.clock().UTC(),
				})
			}
			return err
		}
		return nil
	}
	if a.b.state.retained[partKey] == nil {
		a.b.state.retained[partKey] = make(map[string]self.RetainedGeneration)
	}
	a.b.state.retained[partKey][cp.GenerationID] = cp
	return nil
}

func (a *retentionBridge) GetGenerationRecord(ctx context.Context, subject self.Subject, partition, generationID string) (self.RetainedGeneration, bool, error) {
	partKey, err := a.b.checkScope(ctx, subject, partition, true, "generationId", generationID)
	if err != nil {
		return self.RetainedGeneration{}, false, err
	}

	a.b.state.mu.Lock()
	rec, ok, err := a.loadRetainedFileLocked(subject, partition, partKey, generationID)
	a.b.state.mu.Unlock()
	if err != nil {
		return self.RetainedGeneration{}, false, err
	}
	if !ok {
		return self.RetainedGeneration{}, false, nil
	}
	if !a.b.store.inMemory {
		if err := a.b.store.verifyManifestTripleIfPresent(subject, partition, partKey, generationID); err != nil {
			return self.RetainedGeneration{}, false, err
		}
	}
	return rec.Clone(), true, nil
}

func (a *retentionBridge) ListGenerations(ctx context.Context, subject self.Subject, partition string) ([]self.RetainedGeneration, error) {
	partKey, err := a.b.checkScope(ctx, subject, partition, true, "", "")
	if err != nil {
		return nil, err
	}

	a.b.state.mu.Lock()
	out, err := a.listRetainedPartitionLocked(subject, partition, partKey)
	a.b.state.mu.Unlock()
	if err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Sequence != out[j].Sequence {
			return out[i].Sequence < out[j].Sequence
		}
		return out[i].GenerationID < out[j].GenerationID
	})
	return out, nil
}

func (a *retentionBridge) DeleteGenerationRecord(ctx context.Context, subject self.Subject, partition, generationID string) error {
	partKey, err := a.b.checkScope(ctx, subject, partition, true, "generationId", generationID)
	if err != nil {
		return err
	}

	a.b.state.mu.Lock()
	defer a.b.state.mu.Unlock()
	if err := a.b.store.DeleteGeneration(ctx, subject, partition, generationID); err != nil {
		return err
	}
	if !a.b.store.inMemory {
		target := a.b.bridgeDir(dirBridgeRetention, partKey, safeIDHash("gen", generationID)+".json")
		if outcome, err := removeFileDurable(a.b.store.root, a.b.store.durableFS, target); err != nil {
			if outcome == durable.OutcomeDurabilityUnknown {
				return uncertainErr("delete retained generation dir sync uncertain", durable.ErrDurabilityUnknown, self.ErrOutcomeUncertain, err)
			}
			return err
		}
		return nil
	}
	if byGen := a.b.state.retained[partKey]; byGen != nil {
		delete(byGen, generationID)
		if len(byGen) == 0 {
			delete(a.b.state.retained, partKey)
		}
	}
	return nil
}

func (a *retentionBridge) ListPartitions(ctx context.Context) ([]self.PartitionScope, error) {
	if err := a.b.checkReady(ctx); err != nil {
		return nil, err
	}
	seen := make(map[string]self.PartitionScope)
	for _, sc := range a.b.store.listKnownPartitions() {
		seen[partitionKeyHex(sc.Subject, sc.Partition)] = sc
	}
	a.b.state.mu.Lock()
	for pk, byGen := range a.b.state.retained {
		for _, r := range byGen {
			seen[pk] = self.PartitionScope{Subject: r.Subject, Partition: r.Partition}
			break
		}
	}
	if !a.b.store.inMemory {
		rdir := a.b.bridgeDir(dirBridgeRetention)
		if err := checkPathChainSafe(a.b.store.root, rdir, true); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				a.b.state.mu.Unlock()
				return nil, err
			}
		} else {
			dirs, err := os.ReadDir(rdir)
			if err != nil {
				a.b.state.mu.Unlock()
				return nil, err
			}
			for _, pd := range dirs {
				if pd.Type()&os.ModeSymlink != 0 {
					a.b.state.mu.Unlock()
					return nil, corruptErr("symlink rejected in bridge retention directory", ErrSymlink)
				}
				if !pd.IsDir() || strings.HasPrefix(pd.Name(), ".tmp-") {
					continue
				}
				pk := pd.Name()
				pPath := filepath.Join(rdir, pk)
				if err := checkPathChainSafe(a.b.store.root, pPath, true); err != nil {
					a.b.state.mu.Unlock()
					return nil, err
				}
				files, err := os.ReadDir(pPath)
				if err != nil {
					a.b.state.mu.Unlock()
					return nil, err
				}
				for _, f := range files {
					if f.Type()&os.ModeSymlink != 0 {
						a.b.state.mu.Unlock()
						return nil, corruptErr("symlink rejected in bridge retention partition directory", ErrSymlink)
					}
					if f.IsDir() || strings.HasPrefix(f.Name(), ".tmp-") || !strings.HasSuffix(f.Name(), ".json") {
						continue
					}
					var rec self.RetainedGeneration
					found, derr := decodeStrictJSONFile(a.b.store.root, filepath.Join(pPath, f.Name()), &rec)
					if derr != nil {
						a.b.state.mu.Unlock()
						if found {
							return nil, corruptErr("corrupt retained generation record", self.ErrCorrupt, derr)
						}
						return nil, derr
					}
					if !found {
						continue
					}
					if verr := rec.Validate(); verr != nil ||
						partitionKeyHex(rec.Subject, rec.Partition) != pk ||
						strings.TrimSuffix(f.Name(), ".json") != safeIDHash("gen", rec.GenerationID) {
						a.b.state.mu.Unlock()
						return nil, corruptErr("retained generation record invalid, scope mismatched, or filename mismatched", self.ErrCorrupt, verr)
					}
					if prev, exists := seen[pk]; exists && (!prev.Subject.Equal(rec.Subject) || prev.Partition != rec.Partition) {
						a.b.state.mu.Unlock()
						return nil, corruptErr("retained generation partition scope conflict", self.ErrCorrupt)
					}
					seen[pk] = self.PartitionScope{Subject: rec.Subject, Partition: rec.Partition}
				}
			}
		}
	}
	a.b.state.mu.Unlock()

	out := make([]self.PartitionScope, 0, len(seen))
	for _, sc := range seen {
		out = append(out, sc)
	}
	sort.Slice(out, func(i, j int) bool {
		if k1, k2 := out[i].Subject.Key(), out[j].Subject.Key(); k1 != k2 {
			return k1 < k2
		}
		return out[i].Partition < out[j].Partition
	})
	return out, nil
}

func (a *retentionBridge) loadRetainedFileLocked(subject self.Subject, partition, partKey, genID string) (self.RetainedGeneration, bool, error) {
	if a.b.store.inMemory {
		if byGen := a.b.state.retained[partKey]; byGen != nil {
			r, ok := byGen[genID]
			return r.Clone(), ok, nil
		}
		return self.RetainedGeneration{}, false, nil
	}
	target := a.b.bridgeDir(dirBridgeRetention, partKey, safeIDHash("gen", genID)+".json")
	var rec self.RetainedGeneration
	found, err := decodeStrictJSONFile(a.b.store.root, target, &rec)
	if err != nil {
		if found {
			return self.RetainedGeneration{}, false, corruptErr("corrupt retained generation record", self.ErrCorrupt, err)
		}
		return self.RetainedGeneration{}, false, err
	}
	if !found {
		return self.RetainedGeneration{}, false, nil
	}
	if err := rec.Validate(); err != nil || !rec.Subject.Equal(subject) || rec.Partition != partition || rec.GenerationID != genID {
		return self.RetainedGeneration{}, false, corruptErr("retained generation scope or generationId mismatch", self.ErrCorrupt)
	}
	return rec, true, nil
}

func (a *retentionBridge) listRetainedPartitionLocked(subject self.Subject, partition, partKey string) ([]self.RetainedGeneration, error) {
	if a.b.store.inMemory {
		byGen := a.b.state.retained[partKey]
		out := make([]self.RetainedGeneration, 0, len(byGen))
		for _, rec := range byGen {
			out = append(out, rec.Clone())
		}
		return out, nil
	}
	pDir := a.b.bridgeDir(dirBridgeRetention, partKey)
	if err := checkPathChainSafe(a.b.store.root, pDir, true); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []self.RetainedGeneration{}, nil
		}
		return nil, err
	}
	files, err := os.ReadDir(pDir)
	if err != nil {
		return nil, err
	}
	out := make([]self.RetainedGeneration, 0, len(files))
	for _, f := range files {
		if strings.HasPrefix(f.Name(), ".tmp-") || !strings.HasSuffix(f.Name(), ".json") {
			continue
		}
		var rec self.RetainedGeneration
		found, derr := decodeStrictJSONFile(a.b.store.root, filepath.Join(pDir, f.Name()), &rec)
		if derr != nil {
			if found {
				return nil, corruptErr("corrupt retained generation record in index", self.ErrCorrupt, derr)
			}
			return nil, derr
		}
		if !found {
			continue
		}
		if err := rec.Validate(); err != nil || !rec.Subject.Equal(subject) || rec.Partition != partition ||
			strings.TrimSuffix(f.Name(), ".json") != safeIDHash("gen", rec.GenerationID) {
			return nil, corruptErr("retained generation index filename or scope mismatch", self.ErrCorrupt)
		}
		out = append(out, rec.Clone())
	}
	return out, nil
}

func (s *Store) verifyManifestTripleIfPresent(subject self.Subject, partition, partKey, genID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return err
	}
	_, _, _, _, err := s.readDiskManifestTripleLocked(subject, partition, partKey, genID, true)
	return err
}

func (s *Store) listKnownPartitions() []self.PartitionScope {
	s.mu.Lock()
	defer s.mu.Unlock()
	seen := make(map[string]self.PartitionScope)
	for pk, h := range s.heads {
		seen[pk] = self.PartitionScope{Subject: h.Subject, Partition: h.Partition}
	}
	for pk, byGen := range s.generations {
		for _, g := range byGen {
			seen[pk] = self.PartitionScope{Subject: g.Subject, Partition: g.Partition}
			break
		}
	}
	for pk, byOp := range s.intents {
		for _, in := range byOp {
			seen[pk] = self.PartitionScope{Subject: in.Subject, Partition: in.Partition}
			break
		}
	}
	out := make([]self.PartitionScope, 0, len(seen))
	for _, sc := range seen {
		out = append(out, sc)
	}
	return out
}

func (s *Store) recordBridgeQuarantineEntry(entry QuarantineEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.addQuarantineAndPersistLocked(entry)
}

func (s *Store) recordBridgeQuarantineEntryDurable(entry QuarantineEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return err
	}
	prev := s.quarantine.Clone()
	// Replace any weaker prior bridge-owned entry with the same scoped ID and target
	// so upgrading an uncertain hold to a corrupt hold does not leave a stale duplicate.
	if strings.HasPrefix(entry.Target, "bridge:") && entry.Subject != nil {
		qid := boundBridgeID(entry.ID)
		filtered := make([]QuarantineEntry, 0, len(s.quarantine.Entries))
		for _, e := range s.quarantine.Entries {
			if e.Target == entry.Target && e.PartitionKey == entry.PartitionKey &&
				e.Subject != nil && e.Subject.Equal(*entry.Subject) &&
				boundBridgeID(e.ID) == qid && e.Kind != entry.Kind && e.Kind.IsDurabilityUncertain() {
				continue
			}
			filtered = append(filtered, e)
		}
		s.quarantine.Entries = filtered
	}
	s.addQuarantineLocked(entry)
	if err := s.persistQuarantineLocked(); err != nil {
		if !errors.Is(err, durable.ErrDurabilityUnknown) {
			s.quarantine = prev
		}
		return err
	}
	return nil
}

func retainedIdentityMatches(a, b self.RetainedGeneration) bool {
	return a.Subject.Equal(b.Subject) &&
		a.Partition == b.Partition &&
		a.GenerationID == b.GenerationID &&
		a.ParentID == b.ParentID &&
		a.Sequence == b.Sequence &&
		a.LogicalDigest == b.LogicalDigest &&
		a.PublicationDigest == b.PublicationDigest &&
		a.ManifestDigest == b.ManifestDigest &&
		a.CutDigest == b.CutDigest &&
		a.PublicationOperation == b.PublicationOperation &&
		a.OwnerEpoch == b.OwnerEpoch &&
		slices.Equal(a.ObjectDigests, b.ObjectDigests)
}

// -----------------------------------------------------------------------------
// LeaseTracker bridge
// -----------------------------------------------------------------------------

type leaseBridge struct{ b *storeBridge }

func (a *leaseBridge) AcquireLease(ctx context.Context, lease self.ReaderLease) error {
	if err := a.b.checkReady(ctx); err != nil {
		return err
	}
	if err := lease.Validate(); err != nil {
		return err
	}
	a.b.state.mu.Lock()
	defer a.b.state.mu.Unlock()
	hm, err := loadBridgeMapLocked(a.b, a.b.state.leaseHolder, fileBridgeLeaseMeta, "lease")
	if err != nil {
		return err
	}
	acquired, err := a.b.store.AcquireReaderLease(ctx, ReaderLease{
		Schema:        lease.Schema,
		LeaseID:       lease.LeaseID,
		Subject:       lease.Subject,
		Partition:     lease.Partition,
		GenerationID:  lease.GenerationID,
		PinnedDigests: slices.Clone(lease.PinnedDigests),
		AcquiredAt:    lease.AcquiredAt.UTC(),
		ExpiresAt:     lease.ExpiresAt.UTC(),
	})
	if err != nil {
		return err
	}
	hm[scopedMetaKey(lease.Subject, lease.Partition, lease.LeaseID)] = bridgeLeaseMeta{
		HolderID:     lease.HolderID,
		GenerationID: acquired.GenerationID,
		AcquiredAt:   acquired.AcquiredAt.UTC(),
	}
	return saveBridgeMapLocked(a.b, &a.b.state.leaseHolder, hm, fileBridgeLeaseMeta)
}

func (a *leaseBridge) ReleaseLease(ctx context.Context, subject self.Subject, partition, leaseID string) error {
	if _, err := a.b.checkScope(ctx, subject, partition, true, "leaseId", leaseID); err != nil {
		return err
	}
	a.b.state.mu.Lock()
	defer a.b.state.mu.Unlock()
	hm, err := loadBridgeMapLocked(a.b, a.b.state.leaseHolder, fileBridgeLeaseMeta, "lease")
	if err != nil {
		return err
	}
	if err := a.b.store.releaseScopedLease(subject, partition, leaseID); err != nil {
		return err
	}
	key := scopedMetaKey(subject, partition, leaseID)
	if _, exists := hm[key]; !exists {
		return nil
	}
	delete(hm, key)
	return saveBridgeMapLocked(a.b, &a.b.state.leaseHolder, hm, fileBridgeLeaseMeta)
}

func (a *leaseBridge) ListActiveLeases(ctx context.Context, subject self.Subject, partition string, asOf time.Time) ([]self.ReaderLease, error) {
	if _, err := a.b.checkScope(ctx, subject, partition, true, "", ""); err != nil {
		return nil, err
	}
	a.b.state.mu.Lock()
	active, err := a.b.store.listScopedActiveLeases(subject, partition, asOf.UTC())
	if err != nil {
		a.b.state.mu.Unlock()
		return nil, err
	}
	hm, merr := loadBridgeMapLocked(a.b, a.b.state.leaseHolder, fileBridgeLeaseMeta, "lease")
	a.b.state.mu.Unlock()
	if merr != nil {
		return nil, merr
	}
	out := make([]self.ReaderLease, 0, len(active))
	for _, l := range active {
		holder := "localstore"
		if meta, ok := hm[scopedMetaKey(l.Subject, l.Partition, l.LeaseID)]; ok &&
			meta.HolderID != "" &&
			meta.GenerationID == l.GenerationID &&
			meta.AcquiredAt.UTC().Equal(l.AcquiredAt.UTC()) {
			holder = meta.HolderID
		}
		out = append(out, self.ReaderLease{
			Schema:        l.Schema,
			LeaseID:       l.LeaseID,
			Subject:       l.Subject,
			Partition:     l.Partition,
			GenerationID:  l.GenerationID,
			HolderID:      holder,
			PinnedDigests: slices.Clone(l.PinnedDigests),
			AcquiredAt:    l.AcquiredAt.UTC(),
			ExpiresAt:     l.ExpiresAt.UTC(),
		})
	}
	return out, nil
}

func (s *Store) releaseScopedLease(subject self.Subject, partition, leaseID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return err
	}
	partKey := partitionKeyHex(subject, partition)
	byID := s.leases[partKey]
	if byID == nil {
		return unavailableErr("reader lease not found", ErrLeaseNotFound, self.ErrNotFound)
	}
	existing, ok := byID[leaseID]
	if !ok || !existing.Subject.Equal(subject) || existing.Partition != partition {
		return unavailableErr("reader lease not found", ErrLeaseNotFound, self.ErrNotFound)
	}
	var next []ReaderLease
	for pk, m := range s.leases {
		for id, l := range m {
			if pk == partKey && id == leaseID {
				continue
			}
			next = append(next, l)
		}
	}
	if err := s.persistLeasesLocked(next); err != nil {
		return err
	}
	delete(s.leases[partKey], leaseID)
	if len(s.leases[partKey]) == 0 {
		delete(s.leases, partKey)
	}
	return nil
}

func (s *Store) listScopedActiveLeases(subject self.Subject, partition string, asOf time.Time) ([]ReaderLease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return nil, err
	}
	partKey := partitionKeyHex(subject, partition)
	byID := s.leases[partKey]
	var out []ReaderLease
	for _, l := range byID {
		if l.Subject.Equal(subject) && l.Partition == partition && l.IsActive(asOf) {
			out = append(out, l.Clone())
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].LeaseID < out[j].LeaseID })
	return out, nil
}

// -----------------------------------------------------------------------------
// QuarantineStore bridge
// -----------------------------------------------------------------------------

type quarantineBridge struct{ b *storeBridge }

func (a *quarantineBridge) PutQuarantine(ctx context.Context, rec self.QuarantineRecord) error {
	if err := a.b.checkReady(ctx); err != nil {
		return err
	}
	if err := rec.Validate(); err != nil {
		return err
	}
	partKey := partitionKeyHex(rec.Subject, rec.Partition)

	a.b.state.mu.Lock()
	defer a.b.state.mu.Unlock()
	entries, err := a.loadPartitionQuarantinesLocked(rec.Subject, rec.Partition, partKey)
	if err != nil {
		return err
	}
	cp := rec.Clone()
	if cp.Cleared {
		return invalidErr("quarantine record must not be cleared on put")
	}
	mirrored := cp.Kind != self.QuarantineUncertainIntent
	qid := boundBridgeID(cp.ID)
	nativeEntry, hasNative, err := a.b.store.findScopedStoreQuarantine(cp.Subject, cp.Partition, partKey, qid, false)
	if err != nil {
		return err
	}
	if hasNative && !nativeEntry.Kind.IsDurabilityUncertain() && isSelfUncertainQuarantineKind(cp.Kind) {
		return conflictErr(fmt.Sprintf("cannot downgrade active corrupt quarantine %q to %q", cp.ID, cp.Kind))
	}
	_, hasExactNative, err := a.b.store.findScopedStoreQuarantine(cp.Subject, cp.Partition, partKey, qid, true)
	if err != nil {
		return err
	}
	updated := false
	for i := range entries {
		if boundBridgeID(entries[i].Record.ID) == qid {
			existingActive := !entries[i].Record.Cleared &&
				((!entries[i].MirroredToStore && !hasExactNative) || (entries[i].MirroredToStore && hasExactNative))
			if existingActive && !isSelfUncertainQuarantineKind(entries[i].Record.Kind) && isSelfUncertainQuarantineKind(cp.Kind) {
				return conflictErr(fmt.Sprintf("cannot downgrade active corrupt quarantine %q to %q", cp.ID, cp.Kind))
			}
			stillActive := existingActive && entries[i].MirroredToStore == mirrored && entries[i].Record.Kind == cp.Kind
			if stillActive {
				return nil
			}
			entries[i] = bridgeQuarantineEntry{Record: cp, MirroredToStore: mirrored}
			updated = true
			break
		}
	}
	if !updated {
		entries = append(entries, bridgeQuarantineEntry{Record: cp, MirroredToStore: mirrored})
	}
	if mirrored {
		if err := a.b.store.recordBridgeQuarantineEntryDurable(QuarantineEntry{
			ID:           cp.ID,
			Kind:         QuarantineKind(cp.Kind),
			Subject:      subjectPtr(cp.Subject),
			Partition:    cp.Partition,
			PartitionKey: partKey,
			GenerationID: cp.GenerationID,
			Digest:       cp.ObjectDigest,
			OperationID:  cp.OperationID,
			Target:       "bridge:" + qid,
			Reason:       cp.Reason,
			DetectedAt:   cp.QuarantinedAt.UTC(),
		}); err != nil {
			return err
		}
	}
	return a.savePartitionQuarantinesLocked(partKey, entries)
}

func (a *quarantineBridge) ListQuarantines(ctx context.Context, subject self.Subject, partition string) ([]self.QuarantineRecord, error) {
	partKey, err := a.b.checkScope(ctx, subject, partition, true, "", "")
	if err != nil {
		return nil, err
	}

	a.b.state.mu.Lock()
	nativeEntries, err := a.b.store.listScopedStoreQuarantines(subject, partition, partKey)
	if err != nil {
		a.b.state.mu.Unlock()
		return nil, err
	}
	nativeByID := make(map[string]QuarantineEntry, len(nativeEntries))
	for _, ne := range nativeEntries {
		qid := boundBridgeID(ne.ID)
		if cur, exists := nativeByID[qid]; !exists || quarantineEntrySupersedes(ne, cur) {
			nativeByID[qid] = ne
		}
	}

	stored, merr := a.loadPartitionQuarantinesLocked(subject, partition, partKey)
	a.b.state.mu.Unlock()
	if merr != nil {
		return nil, merr
	}

	seenIDs := make(map[string]bool, len(stored)+len(nativeByID))
	out := make([]self.QuarantineRecord, 0, len(stored)+len(nativeByID))
	for _, st := range stored {
		rec := st.Record.Clone()
		qid := boundBridgeID(rec.ID)
		seenIDs[qid] = true
		if ne, stillActive := nativeByID[qid]; stillActive {
			nativeRec := nativeQuarantineToSelf(ne, subject, partition, qid)
			if rec.Cleared || !st.MirroredToStore || nativeQuarantineSupersedesSidecar(ne, nativeRec, rec) {
				rec = nativeRec
			}
		} else if st.MirroredToStore && !rec.Cleared {
			rec.Cleared = true
		}
		out = append(out, rec)
	}
	for _, ne := range nativeEntries {
		qid := boundBridgeID(ne.ID)
		if seenIDs[qid] {
			continue
		}
		seenIDs[qid] = true
		out = append(out, nativeQuarantineToSelf(nativeByID[qid], subject, partition, qid))
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].QuarantinedAt.Equal(out[j].QuarantinedAt) {
			return out[i].QuarantinedAt.Before(out[j].QuarantinedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

func (a *quarantineBridge) ClearQuarantine(ctx context.Context, subject self.Subject, partition, id string, clearedAt time.Time) error {
	partKey, err := a.b.checkScope(ctx, subject, partition, true, "quarantineId", id)
	if err != nil {
		return err
	}
	if clearedAt.IsZero() {
		clearedAt = a.b.store.clock().UTC()
	} else {
		clearedAt = clearedAt.UTC()
	}
	qid := boundBridgeID(id)

	a.b.state.mu.Lock()
	defer a.b.state.mu.Unlock()
	entries, merr := a.loadPartitionQuarantinesLocked(subject, partition, partKey)
	if merr != nil {
		return merr
	}
	removedNative, hadNative, err := a.b.store.findScopedStoreQuarantine(subject, partition, partKey, qid, true)
	if err != nil {
		return err
	}
	_, hasAnyNative, err := a.b.store.findScopedStoreQuarantine(subject, partition, partKey, qid, false)
	if err != nil {
		return err
	}
	hasBroaderNative := hasAnyNative && !hadNative
	foundIdx := -1
	for i := range entries {
		if boundBridgeID(entries[i].Record.ID) == qid {
			foundIdx = i
			break
		}
	}
	if !hadNative && hasBroaderNative && (foundIdx < 0 || entries[foundIdx].Record.Cleared || entries[foundIdx].MirroredToStore) {
		return conflictErr("cannot clear subject-wide quarantine from a single partition; use store recovery", self.ErrUnauthorized)
	}
	foundStored := false
	if foundIdx >= 0 {
		if hadNative {
			nativeRec := nativeQuarantineToSelf(removedNative, subject, partition, qid)
			if entries[foundIdx].Record.Cleared || !entries[foundIdx].MirroredToStore || nativeQuarantineSupersedesSidecar(removedNative, nativeRec, entries[foundIdx].Record) {
				entries[foundIdx].Record = nativeRec
			}
			entries[foundIdx].MirroredToStore = true
		}
		entries[foundIdx].Record.Cleared = true
		t := clearedAt
		entries[foundIdx].Record.ClearedAt = &t
		foundStored = true
	}
	if !foundStored && hadNative {
		rec := nativeQuarantineToSelf(removedNative, subject, partition, qid)
		rec.Cleared = true
		t := clearedAt
		rec.ClearedAt = &t
		entries = append(entries, bridgeQuarantineEntry{Record: rec, MirroredToStore: true})
		foundStored = true
	}
	if !foundStored {
		return unavailableErr("quarantine record not found", self.ErrNotFound)
	}
	// Persist the cleared sidecar BEFORE clearing the authoritative native hold:
	// a crash or error before native clearing leaves the active native entry intact,
	// which strictly supersedes the cleared sidecar on reopen (fail-closed).
	if err := a.savePartitionQuarantinesLocked(partKey, entries); err != nil {
		return err
	}
	if hadNative {
		return a.b.store.clearScopedStoreQuarantine(subject, partition, partKey, qid)
	}
	return nil
}

func (a *quarantineBridge) loadPartitionQuarantinesLocked(subject self.Subject, partition, partKey string) ([]bridgeQuarantineEntry, error) {
	if a.b.store.inMemory {
		entries := a.b.state.quarantines[partKey]
		out := make([]bridgeQuarantineEntry, len(entries))
		for i, e := range entries {
			out[i] = bridgeQuarantineEntry{Record: e.Record.Clone(), MirroredToStore: e.MirroredToStore}
		}
		return out, nil
	}
	target := a.b.bridgeDir(dirBridgeQuarantines, partKey+".json")
	var entries []bridgeQuarantineEntry
	found, err := decodeStrictJSONFile(a.b.store.root, target, &entries)
	if err != nil {
		if found {
			return nil, corruptErr("corrupt quarantine sidecar", self.ErrCorrupt, err)
		}
		return nil, err
	}
	if !found {
		return []bridgeQuarantineEntry{}, nil
	}
	seen := make(map[string]bool, len(entries))
	for _, e := range entries {
		if verr := e.Record.Validate(); verr != nil || !e.Record.Subject.Equal(subject) || e.Record.Partition != partition {
			return nil, corruptErr("quarantine sidecar record invalid or scope mismatched", self.ErrCorrupt, verr)
		}
		qid := boundBridgeID(e.Record.ID)
		if seen[qid] {
			return nil, corruptErr(fmt.Sprintf("duplicate quarantine sidecar id %q", e.Record.ID), self.ErrCorrupt)
		}
		seen[qid] = true
	}
	return entries, nil
}

func (a *quarantineBridge) savePartitionQuarantinesLocked(partKey string, entries []bridgeQuarantineEntry) error {
	sort.Slice(entries, func(i, j int) bool { return entries[i].Record.ID < entries[j].Record.ID })
	if a.b.store.inMemory {
		cp := make([]bridgeQuarantineEntry, len(entries))
		for i, e := range entries {
			cp[i] = bridgeQuarantineEntry{Record: e.Record.Clone(), MirroredToStore: e.MirroredToStore}
		}
		a.b.state.quarantines[partKey] = cp
		return nil
	}
	return a.b.writeBridgeJSON(a.b.bridgeDir(dirBridgeQuarantines, partKey+".json"), entries)
}

func (s *Store) quarantineEntryMatchesExactPartitionLocked(e QuarantineEntry, subject self.Subject, partition, partKey string) bool {
	if e.PartitionKey != "" {
		return e.PartitionKey == partKey && (e.Subject == nil || e.Subject.Equal(subject))
	}
	if e.Subject != nil {
		return e.Subject.Equal(subject) && e.Partition == partition
	}
	if pk := s.targetPartitionKeyLocked(e.Target); pk != "" {
		return pk == partKey
	}
	return false
}

func (s *Store) findScopedStoreQuarantine(subject self.Subject, partition, partKey, qid string, exactPartition bool) (QuarantineEntry, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return QuarantineEntry{}, false, err
	}
	var best QuarantineEntry
	found := false
	for _, e := range s.quarantine.Entries {
		matches := s.quarantineEntryAppliesToPartitionLocked(e, subject, partition, partKey)
		if exactPartition {
			matches = s.quarantineEntryMatchesExactPartitionLocked(e, subject, partition, partKey)
		}
		if matches && boundBridgeID(e.ID) == qid {
			if !found || quarantineEntrySupersedes(e, best) {
				best = e
				best.Subject = e.Subject.Clone()
				found = true
			}
		}
	}
	return best, found, nil
}

func isSelfUncertainQuarantineKind(k self.QuarantineKind) bool {
	return k == self.QuarantineUncertainDirSync || k == self.QuarantineUncertainIntent
}

func quarantineEntrySupersedes(cand, cur QuarantineEntry) bool {
	candUnc := cand.Kind.IsDurabilityUncertain()
	curUnc := cur.Kind.IsDurabilityUncertain()
	if candUnc != curUnc {
		return !candUnc
	}
	if !cand.DetectedAt.IsZero() && (cur.DetectedAt.IsZero() || cand.DetectedAt.UTC().After(cur.DetectedAt.UTC())) {
		return true
	}
	if !cur.DetectedAt.IsZero() && (cand.DetectedAt.IsZero() || cur.DetectedAt.UTC().After(cand.DetectedAt.UTC())) {
		return false
	}
	if cand.Kind != cur.Kind {
		return cand.Kind < cur.Kind
	}
	return cand.Target < cur.Target
}

func nativeQuarantineSupersedesSidecar(ne QuarantineEntry, nativeRec, sidecar self.QuarantineRecord) bool {
	if nativeRec.Kind != sidecar.Kind {
		return true
	}
	if !ne.DetectedAt.IsZero() && ne.DetectedAt.UTC().After(sidecar.QuarantinedAt.UTC()) {
		return true
	}
	return nativeRec.GenerationID != sidecar.GenerationID ||
		nativeRec.OperationID != sidecar.OperationID ||
		nativeRec.ObjectDigest != sidecar.ObjectDigest
}

func (s *Store) listScopedStoreQuarantines(subject self.Subject, partition, partKey string) ([]QuarantineEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return nil, err
	}
	var out []QuarantineEntry
	for _, e := range s.quarantine.Entries {
		if s.quarantineEntryAppliesToPartitionLocked(e, subject, partition, partKey) {
			cp := e
			cp.Subject = e.Subject.Clone()
			out = append(out, cp)
		}
	}
	return out, nil
}

func (s *Store) clearScopedStoreQuarantine(subject self.Subject, partition, partKey, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return err
	}
	qid := boundBridgeID(id)
	prev := s.quarantine.Clone()
	found := false
	kept := make([]QuarantineEntry, 0, len(s.quarantine.Entries))
	for _, e := range s.quarantine.Entries {
		if s.quarantineEntryMatchesExactPartitionLocked(e, subject, partition, partKey) && boundBridgeID(e.ID) == qid {
			found = true
			continue
		}
		kept = append(kept, e)
	}
	if !found {
		return nil
	}
	s.quarantine.Entries = kept
	s.quarantine.Active = len(kept) > 0
	s.quarantine.UpdatedAt = s.clock().UTC()
	if err := s.persistQuarantineLocked(); err != nil {
		// Fail closed: keep in-memory quarantine hold intact on any persistence error,
		// including ErrDurabilityUnknown, until disk clearing is confirmed.
		s.quarantine = prev
		return err
	}
	return nil
}

func nativeQuarantineToSelf(e QuarantineEntry, subject self.Subject, partition, qid string) self.QuarantineRecord {
	kind := self.QuarantineKind(e.Kind)
	diag := self.DiagCorrupt
	switch e.Kind {
	case QuarantineCorruptIntent:
		kind = self.QuarantineCorruptManifest
	case QuarantineKind(self.QuarantineIncompatibleSchema):
		diag = self.DiagIncompatible
	case QuarantineUncertainDirSync:
		kind = self.QuarantineUncertainDirSync
		diag = self.DiagOutcomeUncertain
	case QuarantineUncertainIntent:
		kind = self.QuarantineUncertainIntent
		diag = self.DiagOutcomeUncertain
	}
	if !kind.Valid() {
		kind = self.QuarantineCorruptManifest
	}
	genID := e.GenerationID
	if validateBoundedID("genId", genID) != nil {
		genID = ""
	}
	opID := e.OperationID
	if validateBoundedID("opId", opID) != nil {
		opID = ""
	}
	dig := e.Digest
	if dig != "" && dig.Validate() != nil {
		dig = ""
	}
	at := e.DetectedAt.UTC()
	if at.IsZero() {
		at = time.Unix(0, 0).UTC()
	}
	return self.QuarantineRecord{
		Schema:        self.SchemaVersion,
		ID:            qid,
		Kind:          kind,
		Subject:       subject,
		Partition:     partition,
		GenerationID:  genID,
		OperationID:   opID,
		ObjectDigest:  dig,
		Diagnostic:    diag,
		Reason:        truncateUTF8Reason(safeQuarantineReason(e, subject), self.MaxReasonLen),
		QuarantinedAt: at,
	}
}

func boundBridgeID(id string) string {
	id = strings.TrimSpace(id)
	if id != "" && len(id) <= self.MaxIDLen && utf8.ValidString(id) {
		return id
	}
	sum := sha256.Sum256([]byte(id))
	return "q-" + hex.EncodeToString(sum[:12])
}

func truncateUTF8Reason(s string, maxBytes int) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "quarantined fail-closed"
	}
	if len(s) <= maxBytes {
		return s
	}
	b := []byte(s)
	n := maxBytes
	for n > 0 && !utf8.RuneStart(b[n]) {
		n--
	}
	return string(b[:n])
}

func cloneSelfRetentionPolicy(p *self.RetentionPolicy) *self.RetentionPolicy {
	if p == nil {
		return nil
	}
	cp := *p
	return &cp
}

func convertStoreRetentionPolicy(p *RetentionPolicy) *self.RetentionPolicy {
	if p == nil || !p.AllowsPersistence() {
		return nil
	}
	period := p.MaxRetentionPeriod
	if period <= 0 {
		period = self.DefaultRetentionPolicy().RetentionPeriod
	}
	maxVer := p.MaxHistoricalVersions
	if maxVer <= 0 {
		maxVer = self.DefaultRetentionPolicy().MaxVersions
	}
	if maxVer > self.MaxListItems {
		maxVer = self.MaxListItems
	}
	return &self.RetentionPolicy{
		Schema:              self.SchemaVersion,
		RetentionPeriod:     period,
		MaxVersions:         maxVer,
		ScratchQuotaBytes:   p.ScratchQuotaBytes,
		MaxExplanationDepth: self.MaxExplanationDepth,
	}
}
