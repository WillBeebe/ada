package localstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"time"

	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/mater/durable"
)

// RecordRevocation persists an instant revocation durably via a pending WAL
// (revocations.pending.json -> revocations.json) and returns the updated
// monotonic RevocationWatermark covering the entire active denial set.
func (s *Store) RecordRevocation(ctx context.Context, rev RevocationRecord) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", unavailableErr("record revocation cancelled", err)
	}
	if rev.Schema == 0 {
		rev.Schema = self.SchemaVersion
	}
	if rev.RevokedAt.IsZero() {
		rev.RevokedAt = s.clock().UTC()
	} else {
		rev.RevokedAt = rev.RevokedAt.UTC()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return "", err
	}
	if rev.ID == "" {
		nextSeq := s.revWatermark + 1
		sum := sha256.Sum256([]byte("rev/v1\x00" + rev.Subject.Key() + "\x00" + rev.Partition + "\x00" + rev.SourceID + "\x00" + rev.RecordKey + "\x00" + rev.AccessLabel + "\x00" + strconv.FormatUint(nextSeq, 10)))
		rev.ID = "rev-" + hex.EncodeToString(sum[:10])
	}
	if err := rev.Validate(); err != nil {
		return "", err
	}

	for _, existing := range s.revocations {
		if existing.ID == rev.ID && existing.Subject.Equal(rev.Subject) && existing.Partition == rev.Partition {
			if existing.SourceID == rev.SourceID && existing.RecordKey == rev.RecordKey &&
				existing.AccessLabel == rev.AccessLabel {
				return s.computeRevocationWatermarkLocked(), nil
			}
			return "", conflictErr(fmt.Sprintf("conflicting revocation id %q", rev.ID))
		}
	}

	var revPartKey string
	if rev.Partition != "" {
		revPartKey = partitionKeyHex(rev.Subject, rev.Partition)
	}
	revIDTag := rev.Subject.Key()[:12] + "-" + rev.ID

	nextWatermark := s.revWatermark + 1
	rev.Watermark = self.Uint64Str(nextWatermark)
	nextRevs := append(slices.Clone(s.revocations), rev)

	if !s.inMemory {
		pendingBytes, err := marshalDeterministicJSON([]RevocationRecord{rev})
		if err != nil {
			return "", err
		}
		pendPath := filepath.Join(s.root, filePendingRevoke)
		if outcome, perr := atomicReplaceBytes(s.root, s.durableFS, pendPath, pendingBytes, nil); perr != nil {
			if outcome == durable.OutcomeDurabilityUnknown {
				s.addQuarantineAndPersistLocked(QuarantineEntry{
					ID:           "q-revpend-" + revIDTag,
					Kind:         QuarantineUncertainDirSync,
					Subject:      subjectPtr(rev.Subject),
					Partition:    rev.Partition,
					PartitionKey: revPartKey,
					Target:       pendPath,
					Phase:        string(durable.PhaseSyncDir),
					Reason:       perr.Error(),
					DetectedAt:   s.clock().UTC(),
				})
				return "", uncertainErr("pending revocation WAL dir sync uncertain", durable.ErrDurabilityUnknown, ErrQuarantined, perr)
			}
			return "", perr
		}

		revsBytes, err := marshalDeterministicJSON(nextRevs)
		if err != nil {
			return "", err
		}
		revPath := filepath.Join(s.root, fileRevocations)
		outcome, rerr := atomicReplaceBytes(s.root, s.durableFS, revPath, revsBytes, nil)
		if rerr != nil {
			if outcome == durable.OutcomeNotReplaced {
				// Restore by removing pending WAL cleanly only when revocations.json was untouched.
				if remOut, remErr := removeFileDurable(s.root, s.durableFS, pendPath); remErr == nil && remOut == durable.OutcomeDurable {
					return "", rerr
				}
				// Pending WAL stayed durable -> apply in memory fail-closed so immediate reads honor it.
				s.revocations = nextRevs
				s.revWatermark = nextWatermark
				return s.computeRevocationWatermarkLocked(), rerr
			}
			s.revocations = nextRevs
			s.revWatermark = nextWatermark
			s.addQuarantineAndPersistLocked(QuarantineEntry{
				ID:           "q-rev-" + revIDTag,
				Kind:         QuarantineUncertainDirSync,
				Subject:      subjectPtr(rev.Subject),
				Partition:    rev.Partition,
				PartitionKey: revPartKey,
				Target:       revPath,
				Phase:        string(durable.PhaseSyncDir),
				Reason:       rerr.Error(),
				DetectedAt:   s.clock().UTC(),
			})
			return s.computeRevocationWatermarkLocked(), uncertainErr("revocation written with uncertain dir sync", durable.ErrDurabilityUnknown, ErrQuarantined, rerr)
		}
		s.revocations = nextRevs
		s.revWatermark = nextWatermark
		if _, clrErr := removeFileDurable(s.root, s.durableFS, pendPath); clrErr != nil {
			return s.computeRevocationWatermarkLocked(), uncertainErr("clear pending revocation WAL uncertain", durable.ErrDurabilityUnknown, clrErr)
		}
		return s.computeRevocationWatermarkLocked(), nil
	}

	s.revocations = nextRevs
	s.revWatermark = nextWatermark
	return s.computeRevocationWatermarkLocked(), nil
}

func (s *Store) computeRevocationWatermarkLocked() string {
	raw, _ := marshalDeterministicJSON(s.revocations)
	sum := sha256.Sum256(raw)
	return fmt.Sprintf("rev-%d-%s", s.revWatermark, hex.EncodeToString(sum[:8]))
}

// RevocationWatermark returns the current durable watermark string combining the
// persisted revocation epoch and digest of the active denial set.
func (s *Store) RevocationWatermark(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", unavailableErr("revocation watermark cancelled", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return "", err
	}
	return s.computeRevocationWatermarkLocked(), nil
}

// Revocations returns persisted revocations matching subject (and optionally partition)
// together with the durable RevocationWatermark.
func (s *Store) Revocations(ctx context.Context, subject self.Subject, partition string) ([]RevocationRecord, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", unavailableErr("revocations cancelled", err)
	}
	if err := subject.Validate(); err != nil {
		return nil, "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return nil, "", err
	}
	out := make([]RevocationRecord, 0, len(s.revocations))
	for _, r := range s.revocations {
		if !r.Subject.Equal(subject) {
			continue
		}
		if partition != "" && r.Partition != "" && r.Partition != partition {
			continue
		}
		out = append(out, r)
	}
	return out, s.computeRevocationWatermarkLocked(), nil
}

// IsRevoked reports whether any persisted revocation matches the given scope.
func (s *Store) IsRevoked(ctx context.Context, subject self.Subject, partition, sourceID, recordKey, accessLabel string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, unavailableErr("is revoked cancelled", err)
	}
	if err := subject.Validate(); err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return false, err
	}
	for _, r := range s.revocations {
		if r.MatchesScope(subject, partition, sourceID, recordKey, accessLabel) {
			return true, nil
		}
	}
	return false, nil
}

// AddTombstone durably records a tombstone preventing deleted optional data,
// purged generations, or revoked snapshots from reappearing across reopen/restore.
func (s *Store) AddTombstone(ctx context.Context, t Tombstone) error {
	if err := ctx.Err(); err != nil {
		return unavailableErr("add tombstone cancelled", err)
	}
	if t.Schema == 0 {
		t.Schema = self.SchemaVersion
	}
	if t.CreatedAt.IsZero() {
		t.CreatedAt = s.clock().UTC()
	} else {
		t.CreatedAt = t.CreatedAt.UTC()
	}
	if t.ID == "" {
		sum := sha256.Sum256([]byte("tomb/v1\x00" + string(t.Kind) + "\x00" + t.Subject.Key() + "\x00" + t.Partition + "\x00" + t.GenerationID + "\x00" + string(t.TargetDigest) + "\x00" + t.SourceID))
		t.ID = "tmb-" + hex.EncodeToString(sum[:10])
	}
	// Direct AddTombstone records a subject-scoped tombstone only, separate from
	// global optional-object reclamation (DeleteOptionalData).
	t.ReclaimedObject = false
	if err := t.Validate(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return err
	}
	next, err := s.mergeTombstoneLocked(s.tombstones, t, s.clock().UTC())
	if err != nil {
		return err
	}
	if tombstoneSlicesEqual(next, s.tombstones) {
		return nil
	}
	if err := s.persistTombstonesLocked(next); err != nil {
		return err
	}
	s.tombstones = next
	return nil
}

func (s *Store) persistTombstonesLocked(list []Tombstone) error {
	if s.inMemory {
		return nil
	}
	raw, err := marshalDeterministicJSON(list)
	if err != nil {
		return err
	}
	tPath := filepath.Join(s.root, fileTombstones)
	outcome, rerr := atomicReplaceBytes(s.root, s.durableFS, tPath, raw, nil)
	if rerr != nil {
		if outcome == durable.OutcomeDurabilityUnknown {
			s.tombstones = list
			s.addQuarantineAndPersistLocked(QuarantineEntry{
				ID:         "q-tmb",
				Kind:       QuarantineUncertainDirSync,
				Target:     tPath,
				Phase:      string(durable.PhaseSyncDir),
				Reason:     rerr.Error(),
				DetectedAt: s.clock().UTC(),
			})
			return uncertainErr("tombstones written with uncertain dir sync", durable.ErrDurabilityUnknown, ErrQuarantined, rerr)
		}
		return rerr
	}
	return nil
}

// Tombstones returns a defensive copy of all persisted tombstones.
func (s *Store) Tombstones(ctx context.Context) ([]Tombstone, error) {
	if err := ctx.Err(); err != nil {
		return nil, unavailableErr("tombstones cancelled", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return nil, err
	}
	out := make([]Tombstone, len(s.tombstones))
	for i, t := range s.tombstones {
		out[i] = t.Clone()
	}
	return out, nil
}

// IsTombstoned reports whether a generation, object digest, or source is tombstoned.
func (s *Store) IsTombstoned(ctx context.Context, subject self.Subject, partition, generationID string, digest self.Digest) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, unavailableErr("is tombstoned cancelled", err)
	}
	if err := subject.Validate(); err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return false, err
	}
	if digest != "" && s.isObjectTombstonedForScopeLocked(subject, partition, digest) {
		return true, nil
	}
	if generationID != "" && s.isGenerationTombstonedLocked(subject, partition, generationID) {
		return true, nil
	}
	return false, nil
}

// DeleteOptionalData tombstones deleted optional data (source + digests) and
// reclaims unreachable optional objects so restoring old snapshots cannot resurrect them.
func (s *Store) DeleteOptionalData(
	ctx context.Context,
	subject self.Subject,
	partition, sourceID string,
	optionalDigests []self.Digest,
	maxSequence self.Uint64Str,
	reason string,
) error {
	if err := ctx.Err(); err != nil {
		return unavailableErr("delete optional data cancelled", err)
	}
	if err := subject.Validate(); err != nil {
		return err
	}
	if err := validateBoundedID("partition", partition); err != nil {
		return err
	}
	if err := validateBoundedID("sourceId", sourceID); err != nil {
		return err
	}
	for _, d := range optionalDigests {
		if err := d.Validate(); err != nil {
			return err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return err
	}
	if s.quarantine.Active {
		return corruptErr("cannot delete optional data while quarantined", ErrQuarantined)
	}
	now := s.clock().UTC()
	for _, d := range optionalDigests {
		if s.isDigestProtectedLocked(d, now) || s.isDigestReferencedByForeignScopeLocked(subject, partition, d) {
			return conflictErr(fmt.Sprintf("object %s is protected by active head, lease, pending intent, or referenced generation", d), ErrProtectedByActive)
		}
	}
	nextTombs := slices.Clone(s.tombstones)
	srcTomb := Tombstone{
		Schema:      self.SchemaVersion,
		Kind:        TombstoneOptionalData,
		Subject:     subject,
		Partition:   partition,
		SourceID:    sourceID,
		MaxSequence: maxSequence,
		Reason:      reason,
		CreatedAt:   now,
	}
	sum := sha256.Sum256([]byte("tmb-opt/v1\x00" + subject.Key() + "\x00" + partition + "\x00" + sourceID))
	srcTomb.ID = "tmb-" + hex.EncodeToString(sum[:10])
	if err := srcTomb.Validate(); err != nil {
		return err
	}
	var err error
	nextTombs, err = s.mergeTombstoneLocked(nextTombs, srcTomb, now)
	if err != nil {
		return err
	}

	for _, d := range optionalDigests {
		objTomb := Tombstone{
			Schema:          self.SchemaVersion,
			Kind:            TombstoneObject,
			Subject:         subject,
			Partition:       partition,
			TargetDigest:    d,
			SourceID:        sourceID,
			MaxSequence:     maxSequence,
			Reason:          reason,
			CreatedAt:       now,
			ReclaimedObject: true,
		}
		osum := sha256.Sum256([]byte("tmb-obj/v1\x00" + subject.Key() + "\x00" + partition + "\x00" + string(d)))
		objTomb.ID = "tmb-" + hex.EncodeToString(osum[:10])
		if err := objTomb.Validate(); err != nil {
			return err
		}
		nextTombs, err = s.mergeTombstoneLocked(nextTombs, objTomb, now)
		if err != nil {
			return err
		}
	}

	if err := s.persistTombstonesLocked(nextTombs); err != nil {
		return err
	}
	s.tombstones = nextTombs

	for _, d := range optionalDigests {
		if s.isDigestProtectedLocked(d, now) || s.isDigestReferencedByForeignScopeLocked(subject, partition, d) {
			continue
		}
		if s.inMemory {
			delete(s.objects, d)
		} else {
			_, _ = removeFileDurable(s.root, s.durableFS, s.objectPath(d))
		}
	}
	return nil
}

func (s *Store) mergeTombstoneLocked(list []Tombstone, t Tombstone, now time.Time) ([]Tombstone, error) {
	if t.TargetDigest != "" {
		if s.isDigestProtectedLocked(t.TargetDigest, now) || s.isDigestReferencedByForeignScopeLocked(t.Subject, t.Partition, t.TargetDigest) {
			return nil, conflictErr(fmt.Sprintf("object %s is protected by active head, lease, pending intent, or referenced generation", t.TargetDigest), ErrProtectedByActive)
		}
	}
	for i, existing := range list {
		if existing.ID != t.ID || !existing.Subject.Equal(t.Subject) || existing.Partition != t.Partition {
			continue
		}
		if existing.Kind != t.Kind || existing.GenerationID != t.GenerationID ||
			existing.TargetDigest != t.TargetDigest || existing.SourceID != t.SourceID {
			return nil, conflictErr(fmt.Sprintf("conflicting tombstone id %q", t.ID))
		}
		if t.ReclaimedObject && !existing.ReclaimedObject {
			if existing.TargetDigest != "" &&
				(s.isDigestProtectedLocked(existing.TargetDigest, now) || s.isDigestReferencedByForeignScopeLocked(existing.Subject, existing.Partition, existing.TargetDigest)) {
				return nil, conflictErr(fmt.Sprintf("object %s is protected by active head, lease, pending intent, or referenced generation", existing.TargetDigest), ErrProtectedByActive)
			}
			out := slices.Clone(list)
			out[i].ReclaimedObject = true
			return out, nil
		}
		return list, nil
	}
	return append(slices.Clone(list), t.Clone()), nil
}

func flattenLeasesLocked(leases map[string]map[string]ReaderLease) []ReaderLease {
	var out []ReaderLease
	for _, byID := range leases {
		for _, l := range byID {
			out = append(out, l)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].LeaseID != out[j].LeaseID {
			return out[i].LeaseID < out[j].LeaseID
		}
		if sk1, sk2 := out[i].Subject.Key(), out[j].Subject.Key(); sk1 != sk2 {
			return sk1 < sk2
		}
		return out[i].Partition < out[j].Partition
	})
	return out
}

// AcquireReaderLease registers a durable lease protecting lease.GenerationID
// and lease.PinnedDigests from garbage collection until release or expiry.
func (s *Store) AcquireReaderLease(ctx context.Context, lease ReaderLease) (ReaderLease, error) {
	if err := ctx.Err(); err != nil {
		return ReaderLease{}, unavailableErr("acquire reader lease cancelled", err)
	}
	now := s.clock().UTC()
	if lease.Schema == 0 {
		lease.Schema = self.SchemaVersion
	}
	if lease.AcquiredAt.IsZero() {
		lease.AcquiredAt = now
	}
	if lease.PinnedDigests == nil {
		lease.PinnedDigests = []self.Digest{}
	}
	if err := lease.Validate(); err != nil {
		return ReaderLease{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return ReaderLease{}, err
	}
	if s.isGenerationTombstonedLocked(lease.Subject, lease.Partition, lease.GenerationID) {
		return ReaderLease{}, unavailableErr("cannot lease tombstoned generation", ErrTombstoned)
	}
	cp := lease.Clone()
	partKey := partitionKeyHex(cp.Subject, cp.Partition)
	nextLeases := make(map[string]map[string]ReaderLease, len(s.leases)+1)
	for pk, byID := range s.leases {
		m := make(map[string]ReaderLease, len(byID))
		for id, l := range byID {
			m[id] = l
		}
		nextLeases[pk] = m
	}
	if nextLeases[partKey] == nil {
		nextLeases[partKey] = make(map[string]ReaderLease)
	}
	nextLeases[partKey][cp.LeaseID] = cp
	if err := s.persistLeasesLocked(flattenLeasesLocked(nextLeases)); err != nil {
		return ReaderLease{}, err
	}
	if s.leases[partKey] == nil {
		s.leases[partKey] = make(map[string]ReaderLease)
	}
	s.leases[partKey][cp.LeaseID] = cp
	return cp.Clone(), nil
}

// ReleaseReaderLease removes an active reader lease. If leaseID exists in
// multiple subjects/partitions, fails closed instead of modifying another subject.
func (s *Store) ReleaseReaderLease(ctx context.Context, leaseID string) error {
	if err := ctx.Err(); err != nil {
		return unavailableErr("release reader lease cancelled", err)
	}
	if err := validateBoundedID("leaseId", leaseID); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return err
	}
	var matches []string
	for pk, byID := range s.leases {
		if _, ok := byID[leaseID]; ok {
			matches = append(matches, pk)
		}
	}
	if len(matches) == 0 {
		return unavailableErr("reader lease not found", ErrLeaseNotFound, self.ErrNotFound)
	}
	if len(matches) > 1 {
		return conflictErr("reader lease id is ambiguous across partitions")
	}
	targetPK := matches[0]
	var next []ReaderLease
	for pk, byID := range s.leases {
		for id, existing := range byID {
			if pk == targetPK && id == leaseID {
				continue
			}
			next = append(next, existing)
		}
	}
	if err := s.persistLeasesLocked(next); err != nil {
		return err
	}
	delete(s.leases[targetPK], leaseID)
	if len(s.leases[targetPK]) == 0 {
		delete(s.leases, targetPK)
	}
	return nil
}

// ListReaderLeases returns all persisted reader leases sorted deterministically.
func (s *Store) ListReaderLeases(ctx context.Context) ([]ReaderLease, error) {
	if err := ctx.Err(); err != nil {
		return nil, unavailableErr("list reader leases cancelled", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return nil, err
	}
	flat := flattenLeasesLocked(s.leases)
	out := make([]ReaderLease, len(flat))
	for i, l := range flat {
		out[i] = l.Clone()
	}
	return out, nil
}

func (s *Store) persistLeasesLocked(list []ReaderLease) error {
	if s.inMemory {
		return nil
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].LeaseID != list[j].LeaseID {
			return list[i].LeaseID < list[j].LeaseID
		}
		if sk1, sk2 := list[i].Subject.Key(), list[j].Subject.Key(); sk1 != sk2 {
			return sk1 < sk2
		}
		return list[i].Partition < list[j].Partition
	})
	raw, err := marshalDeterministicJSON(list)
	if err != nil {
		return err
	}
	lPath := filepath.Join(s.root, fileLeases)
	outcome, rerr := atomicReplaceBytes(s.root, s.durableFS, lPath, raw, nil)
	if rerr != nil {
		if outcome == durable.OutcomeDurabilityUnknown {
			s.addQuarantineAndPersistLocked(QuarantineEntry{
				ID:         "q-leases",
				Kind:       QuarantineUncertainDirSync,
				Target:     lPath,
				Phase:      string(durable.PhaseSyncDir),
				Reason:     rerr.Error(),
				DetectedAt: s.clock().UTC(),
			})
			return uncertainErr("leases written with uncertain dir sync", durable.ErrDurabilityUnknown, ErrQuarantined, rerr)
		}
		return rerr
	}
	return nil
}

// CollectGarbage performs mark-and-sweep retention and orphan staging cleanup
// while strictly protecting active heads, unexpired reader leases, pending/uncertain
// intents, bounded rollback history, and tombstones needed while older snapshots
// can reappear.
func (s *Store) CollectGarbage(ctx context.Context, policy RetentionPolicy) (GCReport, error) {
	if err := ctx.Err(); err != nil {
		return GCReport{}, unavailableErr("collect garbage cancelled", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return GCReport{}, err
	}
	if s.quarantine.Active {
		return GCReport{}, corruptErr("cannot run garbage collection while store is quarantined", ErrQuarantined)
	}

	now := policy.Now
	if now.IsZero() {
		now = s.clock().UTC()
	} else {
		now = now.UTC()
	}

	swept, err := s.sweepOrphanedStagingLocked()
	if err != nil {
		return GCReport{}, err
	}
	report := GCReport{
		ProtectedGenerations: []string{},
		ReclaimedGenerations: []string{},
		OrphanStagingSwept:   swept,
	}

	protectedGen := make(map[string]map[string]bool)
	markGen := func(partKey, genID string) {
		if partKey == "" || genID == "" {
			return
		}
		if protectedGen[partKey] == nil {
			protectedGen[partKey] = make(map[string]bool)
		}
		protectedGen[partKey][genID] = true
	}

	// 1. Protect active head + bounded historical rollback window per partition.
	for partKey, gensMap := range s.generations {
		head, hasHead := s.heads[partKey]
		if hasHead {
			markGen(partKey, head.GenerationID)
		}
		list := make([]self.Generation, 0, len(gensMap))
		for _, g := range gensMap {
			list = append(list, g)
		}
		sort.Slice(list, func(i, j int) bool {
			if list[i].Sequence != list[j].Sequence {
				return list[i].Sequence > list[j].Sequence
			}
			return list[i].GenerationID < list[j].GenerationID
		})
		keptHistory := 0
		for _, g := range list {
			if hasHead && g.GenerationID == head.GenerationID {
				continue
			}
			withinCount := policy.MaxHistoricalVersions > 1 && keptHistory < (policy.MaxHistoricalVersions-1)
			withinPeriod := policy.MaxRetentionPeriod <= 0 || !now.After(g.Cut.AsOf.UTC().Add(policy.MaxRetentionPeriod))
			if policy.MaxHistoricalVersions == 0 && policy.MaxRetentionPeriod > 0 {
				withinCount = true
			}
			if withinCount && withinPeriod {
				markGen(partKey, g.GenerationID)
				keptHistory++
			}
		}
	}

	// 2. Protect active heads even without stored generation manifests, plus leases & pending intents.
	for partKey, head := range s.heads {
		markGen(partKey, head.GenerationID)
		if _, hasManifest := s.generations[partKey][head.GenerationID]; !hasManifest {
			report.ProtectedGenerations = append(report.ProtectedGenerations, head.GenerationID)
		}
	}
	for pk, byID := range s.leases {
		for _, lease := range byID {
			if lease.IsActive(now) {
				markGen(pk, lease.GenerationID)
			}
		}
	}
	for pk, byOp := range s.intents {
		for _, intent := range byOp {
			if intent.Status == IntentPending || intent.Status == IntentUncertain {
				markGen(pk, intent.CandidateGenerationID)
			}
		}
	}

	// 3. Reclaim unprotected generations & collect protected object digests.
	protectedObj := make(map[self.Digest]bool)
	for _, byID := range s.leases {
		for _, lease := range byID {
			if lease.IsActive(now) {
				for _, d := range lease.PinnedDigests {
					protectedObj[d] = true
				}
			}
		}
	}

	nextTombs := slices.Clone(s.tombstones)
	minRetainedByPart := make(map[string]self.Uint64Str)
	unknownMinByPart := make(map[string]bool)
	subjectHasHead := make(map[string]bool)
	recordRetained := func(partKey string, seq self.Uint64Str) {
		if prev, ok := minRetainedByPart[partKey]; !ok || seq < prev {
			minRetainedByPart[partKey] = seq
		}
	}

	type gcReclaimCandidate struct {
		partKey string
		gen     self.Generation
	}
	var candidates []gcReclaimCandidate
	for partKey, gensMap := range s.generations {
		for genID, gen := range gensMap {
			if protectedGen[partKey][genID] {
				report.ProtectedGenerations = append(report.ProtectedGenerations, genID)
				markGenerationProtectedObjects(gen, protectedObj)
				recordRetained(partKey, gen.Sequence)
				continue
			}
			candidates = append(candidates, gcReclaimCandidate{partKey: partKey, gen: gen})
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].partKey != candidates[j].partKey {
			return candidates[i].partKey < candidates[j].partKey
		}
		return candidates[i].gen.GenerationID < candidates[j].gen.GenerationID
	})

	for partKey, head := range s.heads {
		recordRetained(partKey, head.Sequence)
		subjectHasHead[head.Subject.Key()] = true
	}
	for pk, byID := range s.leases {
		for _, lease := range byID {
			if !lease.IsActive(now) {
				continue
			}
			if _, hasManifest := s.generations[pk][lease.GenerationID]; !hasManifest {
				unknownMinByPart[pk] = true
			}
		}
	}
	for pk, byOp := range s.intents {
		for _, intent := range byOp {
			if intent.Status != IntentPending && intent.Status != IntentUncertain {
				continue
			}
			if _, hasManifest := s.generations[pk][intent.CandidateGenerationID]; !hasManifest {
				recordRetained(pk, intent.CandidateSequence)
			}
		}
	}

	// 3b. Plan and validate ALL planned tombstone merges BEFORE persisting or
	// removing any generation manifests or objects.
	if policy.PreserveTombstones {
		for _, cand := range candidates {
			gcTomb := Tombstone{
				Schema:       self.SchemaVersion,
				Kind:         TombstoneGeneration,
				Subject:      cand.gen.Subject,
				Partition:    cand.gen.Partition,
				GenerationID: cand.gen.GenerationID,
				MaxSequence:  cand.gen.Sequence,
				Reason:       "reclaimed by retention GC",
				CreatedAt:    now,
			}
			sum := sha256.Sum256([]byte("tmb-gen/v1\x00" + cand.gen.Subject.Key() + "\x00" + cand.gen.Partition + "\x00" + cand.gen.GenerationID))
			gcTomb.ID = "tmb-" + hex.EncodeToString(sum[:10])
			mergedTombs, merr := s.mergeTombstoneLocked(nextTombs, gcTomb, now)
			if merr != nil {
				return report, merr
			}
			nextTombs = mergedTombs
		}
	}

	// 4. Sweep expired tombstones ONLY if no older snapshot <= t.MaxSequence can
	// reappear within the tombstone's own subject/partition scope, and durably
	// persist the complete retained tombstone set BEFORE deleting any reclaimed
	// generation manifests.
	filteredTombs := make([]Tombstone, 0, len(nextTombs))
	for _, t := range nextTombs {
		expired := t.ExpiresAt != nil && !now.Before(*t.ExpiresAt)
		var olderCanReappear bool
		switch {
		case t.Subject.Tenant == "" || t.Subject.ID == "":
			olderCanReappear = true
		case t.ReclaimedObject:
			// Globally reclaimed object tombstones apply across all existing and
			// future subjects/partitions (isObjectGloballyReclaimedLocked).
			olderCanReappear = true
		case t.Partition == "":
			// Subject-wide tombstone covers existing and future partitions of t.Subject.
			olderCanReappear = t.MaxSequence > 0 || !subjectHasHead[t.Subject.Key()]
		default:
			pk := partitionKeyHex(t.Subject, t.Partition)
			_, hasHead := s.heads[pk]
			minSeq, hasMin := minRetainedByPart[pk]
			olderCanReappear = !hasHead || !hasMin || unknownMinByPart[pk] || (t.MaxSequence > 0 && minSeq <= t.MaxSequence)
		}
		if expired && !olderCanReappear {
			report.ExpiredTombstones++
			continue
		}
		filteredTombs = append(filteredTombs, t)
	}
	report.PreservedTombstones = len(filteredTombs)
	if !tombstoneSlicesEqual(filteredTombs, s.tombstones) {
		if err := s.persistTombstonesLocked(filteredTombs); err != nil {
			return report, err
		}
		s.tombstones = filteredTombs
	}

	// 4b. Now remove planned unprotected generation manifests after durable tombstone persistence.
	for _, cand := range candidates {
		genID := cand.gen.GenerationID
		if !s.inMemory {
			if _, derr := removeFileDurable(s.root, s.durableFS, s.manifestPath(cand.partKey, genID)); derr != nil {
				return report, derr
			}
			if _, derr := removeFileDurable(s.root, s.durableFS, s.manifestSumPath(cand.partKey, genID)); derr != nil {
				return report, derr
			}
			if _, derr := removeFileDurable(s.root, s.durableFS, s.manifestMetaPath(cand.partKey, genID)); derr != nil {
				return report, derr
			}
		}
		delete(s.generations[cand.partKey], genID)
		if ls := s.localSourceIndex[cand.partKey]; ls != nil {
			delete(ls, genID)
		}
		report.ReclaimedGenerations = append(report.ReclaimedGenerations, genID)
	}

	// 5. Reclaim unreachable objects.
	var allDigests []self.Digest
	if s.inMemory {
		for d := range s.objects {
			allDigests = append(allDigests, d)
		}
	} else {
		allDigests, err = s.listDiskObjectDigestsLocked()
		if err != nil {
			return report, err
		}
	}
	for _, d := range allDigests {
		if protectedObj[d] {
			report.ProtectedObjects++
			continue
		}
		var sz int64
		if s.inMemory {
			sz = int64(len(s.objects[d]))
			delete(s.objects, d)
		} else {
			p := s.objectPath(d)
			if info, serr := os.Stat(p); serr == nil {
				sz = info.Size()
			}
			if _, rerr := removeFileDurable(s.root, s.durableFS, p); rerr != nil {
				return report, rerr
			}
		}
		report.ReclaimedObjects++
		report.ReclaimedBytes += sz
	}

	slices.Sort(report.ProtectedGenerations)
	slices.Sort(report.ReclaimedGenerations)
	return report, nil
}

func tombstoneSlicesEqual(a, b []Tombstone) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].ID != b[i].ID || a[i].Kind != b[i].Kind ||
			!a[i].Subject.Equal(b[i].Subject) || a[i].Partition != b[i].Partition ||
			a[i].GenerationID != b[i].GenerationID || a[i].TargetDigest != b[i].TargetDigest ||
			a[i].SourceID != b[i].SourceID || a[i].MaxSequence != b[i].MaxSequence ||
			a[i].ReclaimedObject != b[i].ReclaimedObject {
			return false
		}
	}
	return true
}
