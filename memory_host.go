package ada

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/memory"
)

// MemoryHost binds Catena Ada to github.com/WillBeebe/mater/memory (either
// in-memory Store or crash-safe atomic on-disk FileStore) and synchronizes
// instant revocations with any attached Mater Reading projections.
type MemoryHost struct {
	engine memory.Engine
	root   string

	mu    sync.Mutex
	views []*View[Reading]
}

// NewMemoryHost creates an in-memory rebuildable MemoryHost bound to (tenant, subject).
func NewMemoryHost(tenant, subject string) (*MemoryHost, error) {
	st, err := memory.NewStore(tenant, subject)
	if err != nil {
		return nil, err
	}
	return &MemoryHost{engine: st}, nil
}

// OpenMemoryHost opens or creates a crash-safe atomic disk-backed FileStore
// MemoryHost under root bound to (tenant, subject).
func OpenMemoryHost(root, tenant, subject string) (*MemoryHost, error) {
	fs, err := memory.OpenFileStore(root, tenant, subject)
	if err != nil {
		return nil, err
	}
	return &MemoryHost{engine: fs, root: root}, nil
}

// Engine returns the underlying mater/memory.Engine.
func (h *MemoryHost) Engine() memory.Engine { return h.engine }

// Root returns the on-disk directory when backed by FileStore, or "" for in-memory Store.
func (h *MemoryHost) Root() string { return h.root }

// BuildGeneration builds a staged (and optionally auto-activated) memory generation.
func (h *MemoryHost) BuildGeneration(
	ctx context.Context,
	manifest memory.SourceManifest,
	sources map[string]memory.PagedSource,
	opts memory.BuildOptions,
) (memory.Generation, error) {
	return h.engine.BuildGeneration(ctx, manifest, sources, opts)
}

// ActivateGeneration activates a previously validated generation.
func (h *MemoryHost) ActivateGeneration(ctx context.Context, genID, expectedPolicyRevision string) (memory.Generation, error) {
	return h.engine.ActivateGeneration(ctx, genID, expectedPolicyRevision)
}

// RollbackGeneration atomically restores a previous validated generation while
// preserving the live operational ledger.
func (h *MemoryHost) RollbackGeneration(ctx context.Context, genID string) (memory.Generation, error) {
	return h.engine.RollbackGeneration(ctx, genID)
}

// UpdateLedger updates the authoritative live operational ledger (duties, holds,
// verified acceptance/review receipts).
func (h *MemoryHost) UpdateLedger(ledger memory.Ledger) error {
	return h.engine.UpdateLedger(ledger)
}

// FirstWake synthesizes a bounded, audience-isolated FirstWakeReading against pin.
func (h *MemoryHost) FirstWake(a Audience, pin string, opts memory.FirstWakeOptions) (memory.FirstWakeReading, error) {
	return h.engine.FirstWake(a.ToMemoryAudience(), pin, opts)
}

// Revoke applies an instant revocation to the underlying memory.Engine (purging
// dependent excerpts and cached DerivedSummaries before any rebuild) and
// synchronously invalidates all attached Mater Reading projections.
func (h *MemoryHost) Revoke(rev memory.Revocation) error {
	if err := h.engine.Revoke(rev); err != nil {
		return err
	}
	h.mu.Lock()
	views := append([]*View[Reading](nil), h.views...)
	h.mu.Unlock()
	for _, v := range views {
		v.Approve("")
	}
	return nil
}

// RecordForecast stores an isolated advisory forecast (never mixed into history).
func (h *MemoryHost) RecordForecast(f memory.AdvisoryForecast) error {
	return h.engine.RecordForecast(f)
}

// NewReadingView creates a Mater Projection View[Reading] backed by this
// MemoryHost and registers it for synchronous revocation invalidation.
func (h *MemoryHost) NewReadingView(a Audience, limits mater.Limits, opts ...mater.Options) (*View[Reading], error) {
	v, err := NewReadingFromMemory(h.engine, a, limits, opts...)
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	h.views = append(h.views, v)
	h.mu.Unlock()
	return v, nil
}

// SeedDemoReleaseMemory populates a MemoryHost with a synthetic build 17 -> 18
// correction chain and live ledger (with or without a verified acceptance receipt)
// for CLI demos and integration tests.
func SeedDemoReleaseMemory(ctx context.Context, host *MemoryHost, includeReceipt bool) (Audience, memory.Generation, error) {
	if host == nil {
		return Audience{}, memory.Generation{}, errors.New("ada: nil memory host")
	}
	tenant, subject := host.Engine().Identity()
	aud := Audience{
		Tenant:       tenant,
		Subject:      subject,
		Principal:    "operator",
		Conversation: "release",
		Purpose:      "local-review",
		Task:         "review-1",
	}
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	entry := memory.SourceEntry{
		SourceID:  "release-journal",
		Placement: "seat-a",
		Lineage:   "lin-release-journal",
		Role:      memory.RolePrimary,
		Writer:    "editor",
		Required:  true,
	}
	manifest := memory.SourceManifest{
		ManifestID:     "demo-release-manifest",
		Tenant:         tenant,
		Subject:        subject,
		PolicyRevision: "policy-v1",
		CreatedAt:      now,
		Sources:        []memory.SourceEntry{entry},
	}
	src := memory.NewStaticSource(
		memory.SourceRecord{
			SourceID: entry.SourceID, Placement: entry.Placement, Lineage: entry.Lineage, Role: entry.Role,
			RecordKey: "rk-proposal", LogicalID: "log-proposal", Version: 1, Seq: 1, Status: memory.RecordClosed,
			Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation,
			Purpose: aud.Purpose, Task: aud.Task, Author: "editor", Attribution: memory.AttributionSelf,
			Body: "propose build 17 for release review", ClaimRef: "proposal", Build: 17,
			EventTime: now, RecordedTime: now,
		},
		memory.SourceRecord{
			SourceID: entry.SourceID, Placement: entry.Placement, Lineage: entry.Lineage, Role: entry.Role,
			RecordKey: "rk-amendment", LogicalID: "log-amendment", Version: 1, Seq: 2, Status: memory.RecordClosed,
			Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation,
			Purpose: aud.Purpose, Task: aud.Task, Author: "editor", Attribution: memory.AttributionSelf,
			Body: "amend release candidate to build 18", ClaimRef: "amendment", Supersedes: "proposal",
			CorrectionGround: "resolved regression before review", Build: 18,
			EventTime: now.Add(time.Minute), RecordedTime: now.Add(time.Minute),
		},
	)
	gen, err := host.BuildGeneration(ctx, manifest, map[string]memory.PagedSource{
		memory.SourceKey(entry.SourceID, entry.Placement): src,
	}, memory.BuildOptions{AutoActivate: true, Now: now})
	if err != nil {
		return Audience{}, memory.Generation{}, err
	}
	ledger := memory.Ledger{
		Checkpoint: "ledger-1",
		OpenDuty:   "review-1",
		OpenDuties: []memory.Duty{{ID: "review-1", Summary: "Independent verification for build 18", Blocking: true}},
		UpdatedAt:  now.Add(2 * time.Minute),
	}
	if includeReceipt {
		ledger.Checkpoint = "ledger-2"
		ledger.Acceptance = memory.Receipt{
			Ref:      "ack",
			For:      "amendment",
			Task:     "review-1",
			Claimant: "editor",
			Issuer:   "reviewer",
			Purpose:  "local-review",
			Verified: true,
			IssuedAt: now.Add(2 * time.Minute),
		}
	}
	if err := host.UpdateLedger(ledger); err != nil {
		return Audience{}, memory.Generation{}, err
	}
	return aud, gen, nil
}
