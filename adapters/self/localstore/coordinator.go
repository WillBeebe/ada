package localstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"time"

	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/mater/durable"
)

type subjectFenceRecord struct {
	Schema     int            `json:"schema"`
	Subject    self.Subject   `json:"subject"`
	Epoch      self.Uint64Str `json:"epoch"`
	Token      string         `json:"token"`
	InstanceID string         `json:"instanceId"`
	AcquiredAt time.Time      `json:"acquiredAt"`
	ExpiresAt  time.Time      `json:"expiresAt"`
}

func (f subjectFenceRecord) Validate() error {
	if f.Schema != self.SchemaVersion {
		return invalidErr(fmt.Sprintf("subjectFence schema %d != %d", f.Schema, self.SchemaVersion))
	}
	if err := f.Subject.Validate(); err != nil {
		return err
	}
	if f.Epoch == 0 {
		return staleErr("subjectFence epoch must be >= 1")
	}
	if err := validateBoundedID("subjectFence.token", f.Token); err != nil {
		return err
	}
	if err := validateBoundedID("subjectFence.instanceId", f.InstanceID); err != nil {
		return err
	}
	if f.AcquiredAt.IsZero() || f.ExpiresAt.IsZero() || f.ExpiresAt.Before(f.AcquiredAt) {
		return invalidErr("subjectFence invalid acquiredAt/expiresAt")
	}
	return nil
}

// CurrentEpoch returns the current persisted fencing epoch for subject (0 if none).
func (s *Store) CurrentEpoch(ctx context.Context, subject self.Subject) (self.Uint64Str, error) {
	if err := ctx.Err(); err != nil {
		return 0, unavailableErr("current epoch cancelled", err)
	}
	if err := subject.Validate(); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return 0, err
	}
	if f, ok := s.fences[subject.Key()]; ok {
		return f.Epoch, nil
	}
	return 0, nil
}

// AcquirePublishFence acquires a monotonically increasing single-host owner
// epoch and opaque fence token valid for ttl.
func (s *Store) AcquirePublishFence(ctx context.Context, subject self.Subject, instanceID string, ttl time.Duration) (self.Uint64Str, string, error) {
	if err := ctx.Err(); err != nil {
		return 0, "", unavailableErr("acquire publish fence cancelled", err)
	}
	if err := subject.Validate(); err != nil {
		return 0, "", err
	}
	if err := validateBoundedID("instanceId", instanceID); err != nil {
		return 0, "", err
	}
	if ttl <= 0 || ttl > 24*time.Hour {
		return 0, "", invalidErr("publish fence ttl must be in (0, 24h]")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return 0, "", err
	}
	now := s.clock().UTC()
	var prevEpoch self.Uint64Str
	if cur, ok := s.fences[subject.Key()]; ok {
		prevEpoch = cur.Epoch
	}
	nextEpoch := prevEpoch + 1
	sum := sha256.Sum256([]byte("fence/v1\x00" + subject.Key() + "\x00" + instanceID + "\x00" + strconv.FormatUint(uint64(nextEpoch), 10) + "\x00" + now.Format(time.RFC3339Nano)))
	token := "fence-" + hex.EncodeToString(sum[:16])
	rec := subjectFenceRecord{
		Schema:     self.SchemaVersion,
		Subject:    subject,
		Epoch:      nextEpoch,
		Token:      token,
		InstanceID: instanceID,
		AcquiredAt: now,
		ExpiresAt:  now.Add(ttl),
	}
	if !s.inMemory {
		raw, err := marshalDeterministicJSON(rec)
		if err != nil {
			return 0, "", err
		}
		outcome, rerr := atomicReplaceBytes(s.root, s.durableFS, s.fencePath(subject), raw, nil)
		if rerr != nil {
			if outcome == durable.OutcomeDurabilityUnknown {
				s.fences[subject.Key()] = rec
				s.addQuarantineAndPersistLocked(QuarantineEntry{
					ID:         "q-fence-" + subject.Key()[:16],
					Kind:       QuarantineUncertainDirSync,
					Subject:    subjectPtr(subject),
					Target:     s.fencePath(subject),
					Phase:      string(durable.PhaseSyncDir),
					Reason:     rerr.Error(),
					DetectedAt: now,
				})
				return 0, "", uncertainErr("publish fence directory sync uncertain", durable.ErrDurabilityUnknown, ErrQuarantined, rerr)
			}
			return 0, "", rerr
		}
	}
	s.fences[subject.Key()] = rec
	return nextEpoch, token, nil
}

// ValidatePublishFence checks that (epoch, token) matches the active, unexpired
// fencing lease for subject.
func (s *Store) ValidatePublishFence(ctx context.Context, subject self.Subject, epoch self.Uint64Str, token string) error {
	if err := ctx.Err(); err != nil {
		return unavailableErr("validate publish fence cancelled", err)
	}
	if err := subject.Validate(); err != nil {
		return err
	}
	if epoch == 0 {
		return staleErr("epoch must be >= 1")
	}
	if err := validateBoundedID("token", token); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpenLocked(); err != nil {
		return err
	}
	cur, ok := s.fences[subject.Key()]
	if !ok {
		return staleErr("no publish fence held for subject")
	}
	if cur.Epoch != epoch || cur.Token != token {
		return staleErr("publish fence epoch or token mismatch")
	}
	if !s.clock().UTC().Before(cur.ExpiresAt) {
		return staleErr("publish fence expired")
	}
	return nil
}
