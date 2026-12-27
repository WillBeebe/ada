package localstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"sort"

	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/mater/durable"
)

type manifestMeta struct {
	Schema           int   `json:"schema"`
	LocalSourceIndex *bool `json:"localSourceIndex"`
}

func manifestSumContent(rawGen, rawMeta []byte) []byte {
	genSum := sha256.Sum256(rawGen)
	metaSum := sha256.Sum256(rawMeta)
	return []byte(hex.EncodeToString(genSum[:]) + "  manifest.json\n" + hex.EncodeToString(metaSum[:]) + "  manifest.meta\n")
}

func verifyAndDecodeManifestTriple(rawGen, rawSum, rawMeta []byte) (self.Generation, manifestMeta, string, string, error) {
	if string(rawSum) != string(manifestSumContent(rawGen, rawMeta)) {
		return self.Generation{}, manifestMeta{}, "q-mansum", "manifest or metadata SHA-256 checksum mismatch", corruptErr("generation manifest SHA-256 mismatch", ErrDigestMismatch, ErrQuarantined)
	}
	var gen self.Generation
	if err := self.DecodeStrictJSON(rawGen, &gen); err != nil {
		return self.Generation{}, manifestMeta{}, "q-mandec", fmt.Sprintf("invalid generation manifest JSON: %v", err), corruptErr("decode generation manifest", ErrQuarantined, err)
	}
	if err := gen.Validate(); err != nil {
		return self.Generation{}, manifestMeta{}, "q-manval", fmt.Sprintf("invalid generation manifest fields: %v", err), corruptErr("validate generation manifest", ErrQuarantined, err)
	}
	var meta manifestMeta
	if err := self.DecodeStrictJSON(rawMeta, &meta); err != nil || meta.Schema != self.SchemaVersion || meta.LocalSourceIndex == nil {
		reason := "invalid generation manifest metadata"
		if err != nil {
			reason = fmt.Sprintf("invalid generation manifest metadata: %v", err)
		} else if meta.Schema != self.SchemaVersion {
			reason = fmt.Sprintf("unsupported manifest metadata schema %d", meta.Schema)
		} else if meta.LocalSourceIndex == nil {
			reason = "manifest metadata missing required localSourceIndex field"
		}
		return self.Generation{}, manifestMeta{}, "q-manmeta", reason, corruptErr("generation manifest metadata invalid", ErrQuarantined, err)
	}
	if gen.SourceIndexRef.Digest == "" && *meta.LocalSourceIndex {
		return self.Generation{}, manifestMeta{}, "q-manmeta", "manifest metadata sets localSourceIndex=true without sourceIndexRef", corruptErr("generation manifest metadata inconsistent", ErrQuarantined)
	}
	return gen, meta, "", "", nil
}

// SaveGeneration validates, verifies all seven referenced facet objects, and
// atomically persists a Generation manifest plus SHA-256 checksum and metadata
// files. Re-saving an existing (partition, generationID) with identical bytes
// is idempotent; changed bytes fail closed with ErrConflict.
func (s *Store) SaveGeneration(ctx context.Context, gen self.Generation) error {
	if err := ctx.Err(); err != nil {
		return unavailableErr("save generation cancelled", err)
	}
	if err := gen.Validate(); err != nil {
		return err
	}

	rawGen, err := marshalDeterministicJSON(gen)
	if err != nil {
		return err
	}

	partKey := partitionKeyHex(gen.Subject, gen.Partition)
	s.mu.Lock()
	if err := s.checkOpenLocked(); err != nil {
		s.mu.Unlock()
		return err
	}
	if err := s.checkRetentionPolicyLocked(); err != nil {
		s.mu.Unlock()
		return err
	}
	if qEntry, q := s.partitionQuarantineLocked(gen.Subject, gen.Partition); q {
		reason := safeQuarantineReason(qEntry, gen.Subject)
		s.mu.Unlock()
		return corruptErr("partition quarantined: "+reason, ErrQuarantined)
	}
	if s.isGenerationTombstonedLocked(gen.Subject, gen.Partition, gen.GenerationID) {
		s.mu.Unlock()
		return conflictErr(fmt.Sprintf("generation %q is tombstoned", gen.GenerationID), ErrTombstoned)
	}
	if s.isGenerationRevokedLocked(gen.Subject, gen.Partition, gen.GenerationID) {
		s.mu.Unlock()
		return conflictErr(fmt.Sprintf("partition %q is revoked", gen.Partition), ErrRevoked)
	}
	if exists, err := s.checkExistingGenerationForSaveLocked(partKey, gen, rawGen); err != nil {
		s.mu.Unlock()
		return err
	} else if exists {
		err = s.verifyGenerationLocked(gen)
		s.mu.Unlock()
		return err
	}
	hook := s.faultHook
	s.mu.Unlock()

	if err := invokeHook(ctx, hook, HookBeforeManifestFlush, gen.GenerationID); err != nil {
		return err
	}

	s.mu.Lock()
	if err := s.checkOpenLocked(); err != nil {
		s.mu.Unlock()
		return err
	}
	if err := s.checkRetentionPolicyLocked(); err != nil {
		s.mu.Unlock()
		return err
	}
	if qEntry, q := s.partitionQuarantineLocked(gen.Subject, gen.Partition); q {
		reason := safeQuarantineReason(qEntry, gen.Subject)
		s.mu.Unlock()
		return corruptErr("partition quarantined: "+reason, ErrQuarantined)
	}
	if s.isGenerationTombstonedLocked(gen.Subject, gen.Partition, gen.GenerationID) {
		s.mu.Unlock()
		return conflictErr(fmt.Sprintf("generation %q is tombstoned", gen.GenerationID), ErrTombstoned)
	}
	if s.isGenerationRevokedLocked(gen.Subject, gen.Partition, gen.GenerationID) {
		s.mu.Unlock()
		return conflictErr(fmt.Sprintf("partition %q is revoked", gen.Partition), ErrRevoked)
	}
	if exists, err := s.checkExistingGenerationForSaveLocked(partKey, gen, rawGen); err != nil {
		s.mu.Unlock()
		return err
	} else if exists {
		err = s.verifyGenerationLocked(gen)
		s.mu.Unlock()
		return err
	}

	localIdx := s.determineLocalSourceIndexLocked(gen)
	if err := s.verifyGenerationWithLocalIndexLocked(gen, localIdx); err != nil {
		s.mu.Unlock()
		return err
	}

	if !s.inMemory {
		if err := ensureSafeDir(s.root, s.manifestDir(partKey)); err != nil {
			s.mu.Unlock()
			return err
		}
		metaLocalIdx := localIdx
		metaBytes, merr := marshalDeterministicJSON(manifestMeta{
			Schema:           self.SchemaVersion,
			LocalSourceIndex: &metaLocalIdx,
		})
		if merr != nil {
			s.mu.Unlock()
			return merr
		}
		sumLine := manifestSumContent(rawGen, metaBytes)
		mPath := s.manifestPath(partKey, gen.GenerationID)
		sPath := s.manifestSumPath(partKey, gen.GenerationID)
		metaPath := s.manifestMetaPath(partKey, gen.GenerationID)

		outcome, rerr := atomicReplaceBytes(s.root, s.durableFS, mPath, rawGen, nil)
		if rerr != nil {
			if outcome == durable.OutcomeDurabilityUnknown {
				s.addQuarantineAndPersistLocked(QuarantineEntry{
					ID:           "q-manflush-" + partKey[:12] + "-" + gen.GenerationID,
					Kind:         QuarantineUncertainDirSync,
					Subject:      subjectPtr(gen.Subject),
					Partition:    gen.Partition,
					PartitionKey: partKey,
					GenerationID: gen.GenerationID,
					Target:       mPath,
					Phase:        string(durable.PhaseSyncDir),
					Reason:       rerr.Error(),
					DetectedAt:   s.clock().UTC(),
				})
				s.mu.Unlock()
				return uncertainErr("manifest written with uncertain dir sync", durable.ErrDurabilityUnknown, ErrQuarantined, rerr)
			}
			s.mu.Unlock()
			return rerr
		}
		outcome, rerr = atomicReplaceBytes(s.root, s.durableFS, sPath, sumLine, nil)
		if rerr != nil {
			if outcome == durable.OutcomeDurabilityUnknown {
				s.addQuarantineAndPersistLocked(QuarantineEntry{
					ID:           "q-mansumflush-" + partKey[:12] + "-" + gen.GenerationID,
					Kind:         QuarantineUncertainDirSync,
					Subject:      subjectPtr(gen.Subject),
					Partition:    gen.Partition,
					PartitionKey: partKey,
					GenerationID: gen.GenerationID,
					Target:       sPath,
					Phase:        string(durable.PhaseSyncDir),
					Reason:       rerr.Error(),
					DetectedAt:   s.clock().UTC(),
				})
				s.mu.Unlock()
				return uncertainErr("manifest checksum written with uncertain dir sync", durable.ErrDurabilityUnknown, ErrQuarantined, rerr)
			}
			s.mu.Unlock()
			return rerr
		}
		outcome, rerr = atomicReplaceBytes(s.root, s.durableFS, metaPath, metaBytes, nil)
		if rerr != nil {
			if outcome == durable.OutcomeDurabilityUnknown {
				s.addQuarantineAndPersistLocked(QuarantineEntry{
					ID:           "q-manmetaflush-" + partKey[:12] + "-" + gen.GenerationID,
					Kind:         QuarantineUncertainDirSync,
					Subject:      subjectPtr(gen.Subject),
					Partition:    gen.Partition,
					PartitionKey: partKey,
					GenerationID: gen.GenerationID,
					Target:       metaPath,
					Phase:        string(durable.PhaseSyncDir),
					Reason:       rerr.Error(),
					DetectedAt:   s.clock().UTC(),
				})
				s.mu.Unlock()
				return uncertainErr("manifest metadata written with uncertain dir sync", durable.ErrDurabilityUnknown, ErrQuarantined, rerr)
			}
			s.mu.Unlock()
			return rerr
		}
	} else {
		if err := s.popMemPhaseFaultLocked(durable.PhaseRename, gen.GenerationID); err != nil {
			s.mu.Unlock()
			return wrapSuiErr(self.DiagUnavailable, "manifest flush failed", durable.ErrNotReplaced, err)
		}
	}

	if s.generations[partKey] == nil {
		s.generations[partKey] = make(map[string]self.Generation)
	}
	if s.localSourceIndex[partKey] == nil {
		s.localSourceIndex[partKey] = make(map[string]bool)
	}
	s.generations[partKey][gen.GenerationID] = gen.Clone()
	s.localSourceIndex[partKey][gen.GenerationID] = localIdx
	hook = s.faultHook
	s.mu.Unlock()

	return invokeHook(ctx, hook, HookAfterManifestFlush, gen.GenerationID)
}

func (s *Store) determineLocalSourceIndexLocked(gen self.Generation) bool {
	if gen.SourceIndexRef.Digest == "" {
		return false
	}
	if s.inMemory {
		_, ok := s.objects[gen.SourceIndexRef.Digest]
		return ok
	}
	_, err := os.Lstat(s.objectPath(gen.SourceIndexRef.Digest))
	return err == nil
}

func (s *Store) checkExistingGenerationForSaveLocked(partKey string, gen self.Generation, rawGen []byte) (bool, error) {
	if gens := s.generations[partKey]; gens != nil {
		if existing, ok := gens[gen.GenerationID]; ok {
			existingRaw, err := marshalDeterministicJSON(existing)
			if err != nil {
				return true, err
			}
			if !bytes.Equal(existingRaw, rawGen) {
				return true, conflictErr(fmt.Sprintf("generation %q already exists with different content", gen.GenerationID))
			}
			if !s.inMemory {
				cachedLocal := false
				hasCachedLocal := false
				if ls := s.localSourceIndex[partKey]; ls != nil {
					cachedLocal, hasCachedLocal = ls[gen.GenerationID]
				}
				if !hasCachedLocal {
					s.addQuarantineAndPersistLocked(QuarantineEntry{
						ID:           "q-manmeta-" + partKey[:12] + "-" + gen.GenerationID,
						Kind:         QuarantineCorruptManifest,
						Subject:      subjectPtr(gen.Subject),
						Partition:    gen.Partition,
						PartitionKey: partKey,
						GenerationID: gen.GenerationID,
						Target:       s.manifestMetaPath(partKey, gen.GenerationID),
						Reason:       "cached generation missing localSourceIndex designation",
						DetectedAt:   s.clock().UTC(),
					})
					return true, corruptErr(fmt.Sprintf("generation %q missing cached localSourceIndex designation", gen.GenerationID), ErrQuarantined)
				}
				_, diskRaw, meta, found, derr := s.readDiskManifestTripleLocked(gen.Subject, gen.Partition, partKey, gen.GenerationID, true)
				if derr != nil {
					return true, derr
				}
				if !found {
					mPath := s.manifestPath(partKey, gen.GenerationID)
					s.addQuarantineAndPersistLocked(QuarantineEntry{
						ID:           "q-manmiss-" + partKey[:12] + "-" + gen.GenerationID,
						Kind:         QuarantineCorruptManifest,
						Subject:      subjectPtr(gen.Subject),
						Partition:    gen.Partition,
						PartitionKey: partKey,
						GenerationID: gen.GenerationID,
						Target:       mPath,
						Reason:       "cached generation manifest missing on disk",
						DetectedAt:   s.clock().UTC(),
					})
					return true, corruptErr(fmt.Sprintf("generation %q manifest missing on disk", gen.GenerationID), ErrQuarantined, ErrGenerationNotFound)
				}
				if !bytes.Equal(diskRaw, rawGen) {
					return true, conflictErr(fmt.Sprintf("generation %q on-disk manifest differs", gen.GenerationID))
				}
				if meta.LocalSourceIndex == nil || *meta.LocalSourceIndex != cachedLocal {
					s.addQuarantineAndPersistLocked(QuarantineEntry{
						ID:           "q-manmeta-" + partKey[:12] + "-" + gen.GenerationID,
						Kind:         QuarantineCorruptManifest,
						Subject:      subjectPtr(gen.Subject),
						Partition:    gen.Partition,
						PartitionKey: partKey,
						GenerationID: gen.GenerationID,
						Target:       s.manifestMetaPath(partKey, gen.GenerationID),
						Reason:       "on-disk manifest metadata localSourceIndex disagrees with cached designation",
						DetectedAt:   s.clock().UTC(),
					})
					return true, corruptErr(fmt.Sprintf("generation %q on-disk localSourceIndex mismatch", gen.GenerationID), ErrQuarantined)
				}
			}
			return true, nil
		}
	}
	if s.inMemory {
		return false, nil
	}
	diskGen, diskRaw, meta, found, err := s.readDiskManifestTripleLocked(gen.Subject, gen.Partition, partKey, gen.GenerationID, true)
	if err != nil {
		return false, err
	}
	if !found {
		sPath := s.manifestSumPath(partKey, gen.GenerationID)
		metaPath := s.manifestMetaPath(partKey, gen.GenerationID)
		if _, serr := os.Lstat(sPath); serr == nil {
			s.addQuarantineAndPersistLocked(QuarantineEntry{
				ID:           "q-mansum-" + partKey[:12] + "-" + gen.GenerationID,
				Kind:         QuarantineCorruptManifest,
				Subject:      subjectPtr(gen.Subject),
				Partition:    gen.Partition,
				PartitionKey: partKey,
				GenerationID: gen.GenerationID,
				Target:       sPath,
				Reason:       "orphan manifest checksum without manifest JSON",
				DetectedAt:   s.clock().UTC(),
			})
			return false, corruptErr(fmt.Sprintf("orphan manifest checksum for %q", gen.GenerationID), ErrQuarantined)
		} else if !errors.Is(serr, os.ErrNotExist) {
			return false, corruptErr("manifest checksum stat error", serr)
		}
		if _, merr := os.Lstat(metaPath); merr == nil {
			s.addQuarantineAndPersistLocked(QuarantineEntry{
				ID:           "q-manmeta-" + partKey[:12] + "-" + gen.GenerationID,
				Kind:         QuarantineCorruptManifest,
				Subject:      subjectPtr(gen.Subject),
				Partition:    gen.Partition,
				PartitionKey: partKey,
				GenerationID: gen.GenerationID,
				Target:       metaPath,
				Reason:       "orphan manifest metadata without manifest JSON",
				DetectedAt:   s.clock().UTC(),
			})
			return false, corruptErr(fmt.Sprintf("orphan manifest metadata for %q", gen.GenerationID), ErrQuarantined)
		} else if !errors.Is(merr, os.ErrNotExist) {
			return false, corruptErr("manifest metadata stat error", merr)
		}
		return false, nil
	}
	if !bytes.Equal(diskRaw, rawGen) {
		return true, conflictErr(fmt.Sprintf("generation %q already exists on disk with different content", gen.GenerationID))
	}
	if s.generations[partKey] == nil {
		s.generations[partKey] = make(map[string]self.Generation)
	}
	if s.localSourceIndex[partKey] == nil {
		s.localSourceIndex[partKey] = make(map[string]bool)
	}
	s.generations[partKey][gen.GenerationID] = diskGen
	s.localSourceIndex[partKey][gen.GenerationID] = *meta.LocalSourceIndex
	return true, nil
}

func (s *Store) readDiskManifestTripleLocked(subject self.Subject, partition, partKey, generationID string, quarantineOnCorrupt bool) (self.Generation, []byte, manifestMeta, bool, error) {
	mPath := s.manifestPath(partKey, generationID)
	sPath := s.manifestSumPath(partKey, generationID)
	metaPath := s.manifestMetaPath(partKey, generationID)

	rawGen, err := readSafeFile(s.root, mPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return self.Generation{}, nil, manifestMeta{}, false, nil
		}
		return self.Generation{}, nil, manifestMeta{}, false, err
	}
	rawSum, serr := readSafeFile(s.root, sPath)
	if serr != nil {
		if quarantineOnCorrupt {
			s.addQuarantineAndPersistLocked(QuarantineEntry{
				ID:           "q-mansum-" + partKey[:12] + "-" + generationID,
				Kind:         QuarantineCorruptManifest,
				Subject:      subjectPtr(subject),
				Partition:    partition,
				PartitionKey: partKey,
				GenerationID: generationID,
				Target:       mPath,
				Reason:       fmt.Sprintf("manifest checksum missing/unreadable: %v", serr),
				DetectedAt:   s.clock().UTC(),
			})
		}
		return self.Generation{}, nil, manifestMeta{}, true, corruptErr("generation manifest checksum invalid", ErrQuarantined, serr)
	}
	rawMeta, merr := readSafeFile(s.root, metaPath)
	if merr != nil {
		if quarantineOnCorrupt {
			s.addQuarantineAndPersistLocked(QuarantineEntry{
				ID:           "q-manmeta-" + partKey[:12] + "-" + generationID,
				Kind:         QuarantineCorruptManifest,
				Subject:      subjectPtr(subject),
				Partition:    partition,
				PartitionKey: partKey,
				GenerationID: generationID,
				Target:       metaPath,
				Reason:       fmt.Sprintf("manifest metadata missing/unreadable: %v", merr),
				DetectedAt:   s.clock().UTC(),
			})
		}
		return self.Generation{}, nil, manifestMeta{}, true, corruptErr("generation manifest metadata invalid", ErrQuarantined, merr)
	}
	gen, meta, qPrefix, qReason, verr := verifyAndDecodeManifestTriple(rawGen, rawSum, rawMeta)
	if verr != nil {
		if quarantineOnCorrupt {
			target := mPath
			if qPrefix == "q-manmeta" {
				target = metaPath
			}
			s.addQuarantineAndPersistLocked(QuarantineEntry{
				ID:           qPrefix + "-" + partKey[:12] + "-" + generationID,
				Kind:         QuarantineCorruptManifest,
				Subject:      subjectPtr(subject),
				Partition:    partition,
				PartitionKey: partKey,
				GenerationID: generationID,
				Target:       target,
				Reason:       qReason,
				DetectedAt:   s.clock().UTC(),
			})
		}
		return self.Generation{}, nil, manifestMeta{}, true, verr
	}
	if !gen.Subject.Equal(subject) || gen.Partition != partition || gen.GenerationID != generationID {
		return self.Generation{}, nil, manifestMeta{}, true, conflictErr("loaded generation identity mismatch")
	}
	return gen, rawGen, meta, true, nil
}

// LoadGeneration reads and strictly verifies a Generation manifest and all
// seven referenced facet objects.
func (s *Store) LoadGeneration(ctx context.Context, subject self.Subject, partition, generationID string) (self.Generation, error) {
	if err := ctx.Err(); err != nil {
		return self.Generation{}, unavailableErr("load generation cancelled", err)
	}
	if err := subject.Validate(); err != nil {
		return self.Generation{}, err
	}
	if err := validateBoundedID("partition", partition); err != nil {
		return self.Generation{}, err
	}
	if err := validateBoundedID("generationId", generationID); err != nil {
		return self.Generation{}, err
	}

	partKey := partitionKeyHex(subject, partition)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return self.Generation{}, err
	}
	if s.isGenerationTombstonedLocked(subject, partition, generationID) {
		return self.Generation{}, unavailableErr(fmt.Sprintf("generation %q is tombstoned", generationID), ErrTombstoned, self.ErrNotFound)
	}
	if s.isGenerationRevokedLocked(subject, partition, generationID) {
		return self.Generation{}, unavailableErr(fmt.Sprintf("partition %q is revoked", partition), ErrRevoked, self.ErrNotFound)
	}
	if qEntry, q := s.partitionQuarantineLocked(subject, partition); q {
		return self.Generation{}, corruptErr("partition quarantined: "+safeQuarantineReason(qEntry, subject), ErrQuarantined)
	}

	var gen self.Generation
	var requireSourceIdx bool
	if s.inMemory {
		gens := s.generations[partKey]
		g, ok := gens[generationID]
		if !ok {
			return self.Generation{}, unavailableErr("generation not found", ErrGenerationNotFound, self.ErrNotFound)
		}
		gen = g.Clone()
		requireSourceIdx = s.isLocalSourceIndexLocked(gen)
	} else {
		diskGen, _, meta, found, err := s.readDiskManifestTripleLocked(subject, partition, partKey, generationID, true)
		if err != nil {
			return self.Generation{}, err
		}
		if !found {
			return self.Generation{}, unavailableErr("generation not found", ErrGenerationNotFound, self.ErrNotFound)
		}
		gen = diskGen
		requireSourceIdx = *meta.LocalSourceIndex
		if ls := s.localSourceIndex[partKey]; ls != nil {
			if cachedLocal, ok := ls[generationID]; ok && cachedLocal != requireSourceIdx {
				s.addQuarantineAndPersistLocked(QuarantineEntry{
					ID:           "q-manmeta-" + partKey[:12] + "-" + generationID,
					Kind:         QuarantineCorruptManifest,
					Subject:      subjectPtr(subject),
					Partition:    partition,
					PartitionKey: partKey,
					GenerationID: generationID,
					Target:       s.manifestMetaPath(partKey, generationID),
					Reason:       "on-disk manifest metadata localSourceIndex disagrees with cached designation",
					DetectedAt:   s.clock().UTC(),
				})
				return self.Generation{}, corruptErr(fmt.Sprintf("generation %q on-disk localSourceIndex mismatch", generationID), ErrQuarantined)
			}
		}
	}

	if !gen.Subject.Equal(subject) || gen.Partition != partition || gen.GenerationID != generationID {
		return self.Generation{}, conflictErr("loaded generation identity mismatch")
	}
	if err := s.verifyGenerationWithLocalIndexLocked(gen, requireSourceIdx); err != nil {
		return self.Generation{}, err
	}
	return gen, nil
}

// ListGenerations returns all retained Generation manifests for (subject, partition)
// ordered by Sequence ascending.
func (s *Store) ListGenerations(ctx context.Context, subject self.Subject, partition string) ([]self.Generation, error) {
	if err := ctx.Err(); err != nil {
		return nil, unavailableErr("list generations cancelled", err)
	}
	if err := subject.Validate(); err != nil {
		return nil, err
	}
	if err := validateBoundedID("partition", partition); err != nil {
		return nil, err
	}

	partKey := partitionKeyHex(subject, partition)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return nil, err
	}
	gens := s.generations[partKey]
	out := make([]self.Generation, 0, len(gens))
	for _, g := range gens {
		if g.Subject.Equal(subject) && g.Partition == partition {
			out = append(out, g.Clone())
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Sequence != out[j].Sequence {
			return out[i].Sequence < out[j].Sequence
		}
		return out[i].GenerationID < out[j].GenerationID
	})
	return out, nil
}

// DeleteGeneration removes a non-active, unleased generation manifest.
func (s *Store) DeleteGeneration(ctx context.Context, subject self.Subject, partition, generationID string) error {
	if err := ctx.Err(); err != nil {
		return unavailableErr("delete generation cancelled", err)
	}
	if err := subject.Validate(); err != nil {
		return err
	}
	if err := validateBoundedID("partition", partition); err != nil {
		return err
	}
	if err := validateBoundedID("generationId", generationID); err != nil {
		return err
	}

	partKey := partitionKeyHex(subject, partition)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return err
	}
	if s.quarantine.Active {
		return corruptErr("cannot delete generation while store is quarantined", ErrQuarantined)
	}
	if h, ok := s.heads[partKey]; ok && h.GenerationID == generationID {
		return conflictErr("cannot delete active head generation", ErrProtectedByActive)
	}
	now := s.clock().UTC()
	for _, lease := range s.leases[partKey] {
		if lease.IsActive(now) && lease.Subject.Equal(subject) && lease.Partition == partition && lease.GenerationID == generationID {
			return conflictErr("cannot delete generation protected by active reader lease", ErrProtectedByActive)
		}
	}
	for _, intent := range s.intents[partKey] {
		if (intent.Status == IntentPending || intent.Status == IntentUncertain) &&
			intent.Subject.Equal(subject) && intent.Partition == partition && intent.CandidateGenerationID == generationID {
			return conflictErr("cannot delete generation referenced by pending/uncertain intent", ErrProtectedByActive)
		}
	}
	if !s.inMemory {
		if _, err := removeFileDurable(s.root, s.durableFS, s.manifestPath(partKey, generationID)); err != nil {
			return err
		}
		if _, err := removeFileDurable(s.root, s.durableFS, s.manifestSumPath(partKey, generationID)); err != nil {
			return err
		}
		if _, err := removeFileDurable(s.root, s.durableFS, s.manifestMetaPath(partKey, generationID)); err != nil {
			return err
		}
	}
	if gens := s.generations[partKey]; gens != nil {
		delete(gens, generationID)
	}
	if ls := s.localSourceIndex[partKey]; ls != nil {
		delete(ls, generationID)
	}
	return nil
}

// RecordIntent durably records a publication intent before head replacement.
// Re-recording the exact same OperationID with identical bindings is idempotent;
// reusing an OperationID with a changed input binding fails closed with ErrIntentConflict.
func (s *Store) RecordIntent(ctx context.Context, intent PublicationIntent) error {
	if err := ctx.Err(); err != nil {
		return unavailableErr("record intent cancelled", err)
	}
	now := s.clock().UTC()
	if intent.Schema == 0 {
		intent.Schema = self.SchemaVersion
	}
	if intent.Status == "" {
		intent.Status = IntentPending
	}
	if intent.CreatedAt.IsZero() {
		intent.CreatedAt = now
	}
	if intent.UpdatedAt.IsZero() {
		intent.UpdatedAt = now
	}
	if err := intent.Validate(); err != nil {
		return err
	}

	partKey := partitionKeyHex(intent.Subject, intent.Partition)
	s.mu.Lock()
	if err := s.checkOpenLocked(); err != nil {
		s.mu.Unlock()
		return err
	}
	if byOp := s.intents[partKey]; byOp != nil {
		if existing, ok := byOp[intent.OperationID]; ok {
			if !existing.SameBinding(intent) {
				s.mu.Unlock()
				return conflictErr(fmt.Sprintf("operationId %q already bound to different cut or candidate", intent.OperationID), ErrIntentConflict)
			}
			s.mu.Unlock()
			return nil
		}
	}
	hook := s.faultHook
	s.mu.Unlock()

	if err := invokeHook(ctx, hook, HookBeforeIntentRecord, intent.OperationID); err != nil {
		return err
	}

	s.mu.Lock()
	if err := s.checkOpenLocked(); err != nil {
		s.mu.Unlock()
		return err
	}
	if byOp := s.intents[partKey]; byOp != nil {
		if existing, ok := byOp[intent.OperationID]; ok {
			if !existing.SameBinding(intent) {
				s.mu.Unlock()
				return conflictErr(fmt.Sprintf("operationId %q already bound to different cut or candidate", intent.OperationID), ErrIntentConflict)
			}
			s.mu.Unlock()
			return nil
		}
	}
	if err := s.saveIntentLocked(intent); err != nil {
		s.mu.Unlock()
		return err
	}
	hook = s.faultHook
	s.mu.Unlock()

	return invokeHook(ctx, hook, HookAfterIntentRecord, intent.OperationID)
}

func (s *Store) saveIntentLocked(intent PublicationIntent) error {
	cp := intent.Clone()
	partKey := partitionKeyHex(cp.Subject, cp.Partition)
	if !s.inMemory {
		raw, err := marshalDeterministicJSON(cp)
		if err != nil {
			return err
		}
		iPath := s.intentPath(partKey, cp.OperationID)
		outcome, rerr := atomicReplaceBytes(s.root, s.durableFS, iPath, raw, nil)
		if rerr != nil {
			if outcome == durable.OutcomeDurabilityUnknown {
				if s.intents[partKey] == nil {
					s.intents[partKey] = make(map[string]PublicationIntent)
				}
				s.intents[partKey][cp.OperationID] = cp
				s.addQuarantineAndPersistLocked(QuarantineEntry{
					ID:           "q-int-" + partKey[:12] + "-" + cp.OperationID,
					Kind:         QuarantineUncertainDirSync,
					Subject:      subjectPtr(cp.Subject),
					Partition:    cp.Partition,
					PartitionKey: partKey,
					GenerationID: cp.CandidateGenerationID,
					OperationID:  cp.OperationID,
					Target:       iPath,
					Phase:        string(durable.PhaseSyncDir),
					Reason:       rerr.Error(),
					DetectedAt:   s.clock().UTC(),
				})
				return uncertainErr("intent written with uncertain directory sync", durable.ErrDurabilityUnknown, ErrQuarantined, rerr)
			}
			return rerr
		}
	} else {
		if err := s.popMemPhaseFaultLocked(durable.PhaseRename, cp.OperationID); err != nil {
			return wrapSuiErr(self.DiagUnavailable, "intent record failed", durable.ErrNotReplaced, err)
		}
	}
	if s.intents[partKey] == nil {
		s.intents[partKey] = make(map[string]PublicationIntent)
	}
	s.intents[partKey][cp.OperationID] = cp
	return nil
}

func (s *Store) findUniqueIntentByOpIDLocked(operationID string) (string, PublicationIntent, int) {
	var (
		matchPK string
		match   PublicationIntent
		count   int
	)
	for pk, byOp := range s.intents {
		if intent, ok := byOp[operationID]; ok {
			matchPK = pk
			match = intent
			count++
		}
	}
	return matchPK, match, count
}

// GetIntent returns the stored PublicationIntent for operationID, if uniquely present.
func (s *Store) GetIntent(ctx context.Context, operationID string) (PublicationIntent, bool, error) {
	if err := ctx.Err(); err != nil {
		return PublicationIntent{}, false, unavailableErr("get intent cancelled", err)
	}
	if err := validateBoundedID("operationId", operationID); err != nil {
		return PublicationIntent{}, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return PublicationIntent{}, false, err
	}
	_, intent, count := s.findUniqueIntentByOpIDLocked(operationID)
	if count == 0 {
		return PublicationIntent{}, false, nil
	}
	if count > 1 {
		return PublicationIntent{}, false, conflictErr("operationId matches intents across multiple partitions", ErrIntentConflict)
	}
	return intent.Clone(), true, nil
}

// ListIntents returns all persisted PublicationIntents sorted by CreatedAt then Partition/OperationID.
func (s *Store) ListIntents(ctx context.Context) ([]PublicationIntent, error) {
	if err := ctx.Err(); err != nil {
		return nil, unavailableErr("list intents cancelled", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return nil, err
	}
	var out []PublicationIntent
	for _, byOp := range s.intents {
		for _, in := range byOp {
			out = append(out, in.Clone())
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		if out[i].OperationID != out[j].OperationID {
			return out[i].OperationID < out[j].OperationID
		}
		return partitionKeyHex(out[i].Subject, out[i].Partition) < partitionKeyHex(out[j].Subject, out[j].Partition)
	})
	return out, nil
}

// MarkIntentCommitted transitions the matching (head.Subject, head.Partition, operationID)
// intent to IntentCommitted with head.
func (s *Store) MarkIntentCommitted(ctx context.Context, operationID string, head self.HeadValue) error {
	if err := ctx.Err(); err != nil {
		return unavailableErr("mark intent committed cancelled", err)
	}
	if err := validateBoundedID("operationId", operationID); err != nil {
		return err
	}
	if err := head.Validate(); err != nil {
		return err
	}
	partKey := partitionKeyHex(head.Subject, head.Partition)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return err
	}
	var intent PublicationIntent
	var ok bool
	if byOp := s.intents[partKey]; byOp != nil {
		intent, ok = byOp[operationID]
	}
	if !ok {
		return unavailableErr("intent not found", self.ErrNotFound)
	}
	cp := head
	intent.Status = IntentCommitted
	intent.CommittedHead = &cp
	intent.UpdatedAt = s.clock().UTC()
	intent.Reason = ""
	return s.saveIntentLocked(intent)
}

// MarkIntentAborted marks an intent as aborted after proving absence.
func (s *Store) MarkIntentAborted(ctx context.Context, operationID, reason string) error {
	return s.setIntentOutcome(ctx, operationID, IntentAborted, reason)
}

// MarkIntentUncertain holds an intent in IntentUncertain pending reconciliation.
func (s *Store) MarkIntentUncertain(ctx context.Context, operationID, reason string) error {
	return s.setIntentOutcome(ctx, operationID, IntentUncertain, reason)
}

func (s *Store) setIntentOutcome(ctx context.Context, operationID string, status IntentStatus, reason string) error {
	if err := ctx.Err(); err != nil {
		return unavailableErr("update intent cancelled", err)
	}
	if err := validateBoundedID("operationId", operationID); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return err
	}
	_, intent, count := s.findUniqueIntentByOpIDLocked(operationID)
	if count == 0 {
		return unavailableErr("intent not found", self.ErrNotFound)
	}
	if count > 1 {
		return conflictErr("operationId matches intents across multiple partitions", ErrIntentConflict)
	}
	intent.Status = status
	intent.Reason = reason
	intent.UpdatedAt = s.clock().UTC()
	return s.saveIntentLocked(intent)
}

// LookupPublication reconciles whether operationID committed durably (via
// active head, retained generation ancestry, or durable publication index),
// is proven absent (unbroken lineage from current head back to expected parent
// without operationID), or is unknowable (LookupUncertain -> hold, never blind retry).
func (s *Store) LookupPublication(ctx context.Context, subject self.Subject, partition, operationID string) (PublicationLookup, error) {
	if err := ctx.Err(); err != nil {
		return PublicationLookup{}, unavailableErr("lookup publication cancelled", err)
	}
	if err := subject.Validate(); err != nil {
		return PublicationLookup{}, err
	}
	if err := validateBoundedID("partition", partition); err != nil {
		return PublicationLookup{}, err
	}
	if err := validateBoundedID("operationId", operationID); err != nil {
		return PublicationLookup{}, err
	}

	partKey := partitionKeyHex(subject, partition)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return PublicationLookup{}, err
	}

	var intentPtr *PublicationIntent
	var intent PublicationIntent
	var hasIntent bool
	if byOp := s.intents[partKey]; byOp != nil {
		intent, hasIntent = byOp[operationID]
	}
	if hasIntent {
		if !intent.Subject.Equal(subject) || intent.Partition != partition {
			return PublicationLookup{}, conflictErr("intent belongs to a different subject or partition", ErrIntentConflict)
		}
		cp := intent.Clone()
		intentPtr = &cp
	}

	// Check quarantine state on this partition before trusting raw disk pointers.
	if qEntry, q := s.partitionQuarantineLocked(subject, partition); q {
		return PublicationLookup{
			Outcome:     LookupUncertain,
			OperationID: operationID,
			Intent:      intentPtr,
			Reason:      "partition quarantined: " + safeQuarantineReason(qEntry, subject),
		}, nil
	}

	head, hasHead := s.heads[partKey]
	if !s.inMemory {
		if diskHead, ok, err := s.readHeadFileLocked(subject, partition, partKey); err != nil {
			return PublicationLookup{
				Outcome:     LookupUncertain,
				OperationID: operationID,
				Intent:      intentPtr,
				Reason:      err.Error(),
			}, nil
		} else {
			head, hasHead = diskHead, ok
		}
	}

	// 1. Direct match on active head.
	if hasHead && head.PublicationOperation == operationID {
		if hasIntent && (head.GenerationID != intent.CandidateGenerationID || head.LogicalDigest != intent.CandidateLogicalDigest) {
			return PublicationLookup{
				Outcome:     LookupUncertain,
				OperationID: operationID,
				Intent:      intentPtr,
				Reason:      "head operationId matches but candidate digest/generation mismatch",
			}, nil
		}
		cp := head
		return PublicationLookup{
			Outcome:     LookupCommitted,
			OperationID: operationID,
			Head:        &cp,
			Intent:      intentPtr,
		}, nil
	}

	// 2. Match in durable publication index.
	pubByGen := make(map[string]PublicationRecord)
	for _, r := range s.publications[partKey] {
		pubByGen[r.GenerationID] = r
		if r.OperationID == operationID {
			if hasIntent && (r.GenerationID != intent.CandidateGenerationID || r.LogicalDigest != intent.CandidateLogicalDigest) {
				return PublicationLookup{
					Outcome:     LookupUncertain,
					OperationID: operationID,
					Intent:      intentPtr,
					Reason:      "publication record matches operationId with mismatched candidate",
				}, nil
			}
			recCopy := r
			var headPtr *self.HeadValue
			if hasHead {
				hcp := head
				headPtr = &hcp
			}
			return PublicationLookup{
				Outcome:          LookupCommitted,
				OperationID:      operationID,
				Head:             headPtr,
				Record:           &recCopy,
				Intent:           intentPtr,
				ProvenInAncestry: true,
			}, nil
		}
	}

	// 3. Walk retained lineage backwards from active head.
	gens := s.generations[partKey]
	if hasHead {
		curID := head.GenerationID
		curSeq := head.Sequence
		curParent := head.ParentID
		steps := 0
		reachedBase := false
		for curID != "" && steps <= self.MaxListItems {
			steps++
			if gen, ok := gens[curID]; ok {
				if gen.PublicationOperation == operationID {
					if hasIntent && (gen.GenerationID != intent.CandidateGenerationID || gen.LogicalDigest != intent.CandidateLogicalDigest) {
						return PublicationLookup{
							Outcome:     LookupUncertain,
							OperationID: operationID,
							Intent:      intentPtr,
							Reason:      "ancestry matches operationId with mismatched candidate",
						}, nil
					}
					hcp := head
					return PublicationLookup{
						Outcome:          LookupCommitted,
						OperationID:      operationID,
						Head:             &hcp,
						Intent:           intentPtr,
						ProvenInAncestry: true,
					}, nil
				}
				curSeq = gen.Sequence
				curParent = gen.ParentID
			} else if rec, ok := pubByGen[curID]; ok {
				if rec.OperationID == operationID {
					hcp := head
					recCopy := rec
					return PublicationLookup{
						Outcome:          LookupCommitted,
						OperationID:      operationID,
						Head:             &hcp,
						Record:           &recCopy,
						Intent:           intentPtr,
						ProvenInAncestry: true,
					}, nil
				}
				curSeq = rec.Sequence
				curParent = rec.ParentID
			} else {
				// Gap in retained lineage before reaching base.
				break
			}
			if hasIntent {
				if intent.ExpectedSequence == 0 && curSeq == 1 {
					reachedBase = true
					break
				}
				if curID == intent.ExpectedParentID && curSeq == intent.ExpectedSequence {
					reachedBase = true
					break
				}
				if curSeq <= intent.ExpectedSequence {
					break
				}
			} else if curSeq == 1 {
				reachedBase = true
				break
			}
			curID = curParent
		}

		if hasIntent && intent.Status == IntentAborted {
			return PublicationLookup{
				Outcome:     LookupAbsent,
				OperationID: operationID,
				Intent:      intentPtr,
				Reason:      "intent marked aborted",
			}, nil
		}
		if hasIntent && head.Sequence < intent.ExpectedSequence {
			return PublicationLookup{
				Outcome:     LookupAbsent,
				OperationID: operationID,
				Intent:      intentPtr,
				Reason:      "current head sequence precedes intent expectedSequence",
			}, nil
		}
		if hasIntent && head.GenerationID == intent.ExpectedParentID && head.Sequence == intent.ExpectedSequence {
			return PublicationLookup{
				Outcome:     LookupAbsent,
				OperationID: operationID,
				Intent:      intentPtr,
				Reason:      "head remained at expected parent",
			}, nil
		}
		if reachedBase {
			return PublicationLookup{
				Outcome:     LookupAbsent,
				OperationID: operationID,
				Intent:      intentPtr,
				Reason:      "unbroken ancestry back to expected parent proved operation absent",
			}, nil
		}
		return PublicationLookup{
			Outcome:     LookupUncertain,
			OperationID: operationID,
			Intent:      intentPtr,
			Reason:      "lineage gap prevents proving publication or absence",
		}, nil
	}

	// No head exists on partition.
	if hasIntent && intent.Status == IntentUncertain {
		return PublicationLookup{
			Outcome:     LookupUncertain,
			OperationID: operationID,
			Intent:      intentPtr,
			Reason:      "intent held uncertain with no committed head",
		}, nil
	}
	return PublicationLookup{
		Outcome:     LookupAbsent,
		OperationID: operationID,
		Intent:      intentPtr,
		Reason:      "no head exists for partition",
	}, nil
}
