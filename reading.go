package ada

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/decision"
	"github.com/WillBeebe/mater/memory"
)

// Audience is bound at construction, not supplied by a model or query.
type Audience struct {
	Tenant, Subject, Principal, Conversation, Purpose, Task string
}

// Claim is an attributed reference, never an instruction. A source must
// supply one complete correction chain in predecessor order for this task.
type Claim struct {
	Ref, Author, Supersedes string
	Build                   int
}

// Receipt binds one host-verified fact to a particular claim. An empty
// receipt means unknown. Transport evidence cannot stand in for a review.
type Receipt struct{ Ref, For string }

// Ledger comes from the current owner, never from the historical index.
type Ledger struct {
	Checkpoint, OpenDuty string
	Acceptance, Review   Receipt
}

// Evidence is a bounded, already authorized join for ONE audience and task.
// Pin must cover the source generation, policy revision and ledger checkpoint.
// The loader verifies provenance; this type is not a verifier or a wire format.
type Evidence struct {
	Audience Audience
	Pin      string
	Complete bool
	History  []Claim
	Live     Ledger
}

// Source must enforce the binding before retrieval and the byte ceiling before
// allocation, and return an immutable snapshot. Never load raw prompt text.
type Source func(ctx context.Context, audience Audience, pin string, maxBytes int) (Evidence, error)

// Reading reports the latest correction and separately cites each current
// receipt. A missing reference cannot be reinterpreted as a rejection.
type Reading struct {
	Pin           string `json:"pin"`
	Checkpoint    string `json:"checkpoint"`
	OpenDuty      string `json:"openDuty,omitempty"`
	Build         int    `json:"build"`
	Claim         string `json:"claim"`
	Author        string `json:"author"`
	Supersedes    string `json:"supersedes,omitempty"`
	Acceptance    string `json:"acceptance"`
	AcceptanceRef string `json:"acceptanceRef,omitempty"`
	Review        string `json:"review"`
	ReviewRef     string `json:"reviewRef,omitempty"`
}

// NewReading builds the local release-review profile. It observes a duty;
// it cannot create, dispatch or close one.
func NewReading(a Audience, source Source, limits mater.Limits) (*View[Reading], error) {
	if source == nil || a.Subject == "" || a.Principal == "" || a.Conversation == "" || a.Purpose == "" || a.Task == "" {
		return nil, errors.New("ada: incomplete reading binding")
	}
	scope := mater.Scope{Tenant: a.Tenant, Application: "release-reading", Kind: mater.Projection,
		Subject: decision.Version("audience/v1", a.Subject, a.Principal, a.Conversation, a.Purpose, a.Task)}
	load := func(ctx context.Context, pin string, l mater.Limits) (Evidence, int, error) {
		e, err := source(ctx, a, pin, l.MaxBytes)
		if err != nil {
			return Evidence{}, 0, err
		}
		if e.Audience != a || e.Pin != pin || !e.Complete || e.Live.Checkpoint == "" {
			return Evidence{}, 0, errors.New("ada: missing or mismatched evidence boundary")
		}
		if len(e.History) == 0 || len(e.History) > l.MaxItems {
			return Evidence{}, 0, errors.New("ada: missing or oversized correction chain")
		}
		b, err := json.Marshal(e)
		return e, len(b), err
	}
	return newView(scope, limits, load, read)
}

func read(e Evidence) (Reading, error) {
	seen := make(map[string]bool, len(e.History))
	var head Claim
	for _, c := range e.History {
		if c.Ref == "" || c.Author == "" || c.Build < 1 || seen[c.Ref] || c.Supersedes != head.Ref {
			return Reading{}, errors.New("ada: incomplete, ambiguous or cyclic history")
		}
		seen[c.Ref] = true
		head = c
	}
	l := e.Live
	if l.Acceptance.Ref != "" && l.Acceptance.Ref == l.Review.Ref {
		return Reading{}, errors.New("ada: delivery is not a review")
	}
	r := Reading{Pin: e.Pin, Checkpoint: l.Checkpoint, OpenDuty: l.OpenDuty, Build: head.Build,
		Claim: head.Ref, Author: head.Author, Supersedes: head.Supersedes, Acceptance: "unknown", Review: "unknown"}
	if l.Acceptance.Ref != "" && l.Acceptance.For == head.Ref {
		r.Acceptance, r.AcceptanceRef = "confirmed", l.Acceptance.Ref
	}
	if l.Review.Ref != "" && l.Review.For == head.Ref {
		r.Review, r.ReviewRef = "verified", l.Review.Ref
	}
	return r, nil
}

// ToMemoryAudience converts a release-reading Audience to a mater/memory.Audience.
func (a Audience) ToMemoryAudience() memory.Audience {
	return memory.Audience{
		Tenant:       a.Tenant,
		Subject:      a.Subject,
		Principal:    a.Principal,
		Conversation: a.Conversation,
		Purpose:      a.Purpose,
		Task:         a.Task,
	}
}

// NewReadingFromMemory builds a Mater Projection View[Reading] backed directly
// by a github.com/WillBeebe/mater/memory.Engine (in-memory Store or atomic disk
// FileStore). It synthesizes bounded first-wake readings against the approved
// generation pin without moving authority into the reducer.
func NewReadingFromMemory(engine memory.Engine, a Audience, limits mater.Limits, opts ...mater.Options) (*View[Reading], error) {
	if engine == nil || a.Tenant == "" || a.Subject == "" || a.Principal == "" || a.Conversation == "" || a.Purpose == "" || a.Task == "" {
		return nil, errors.New("ada: incomplete memory reading binding")
	}
	var mopts mater.Options
	if len(opts) > 0 {
		mopts = opts[0]
	}
	scope := mater.Scope{
		Tenant:      a.Tenant,
		Application: "release-reading-memory",
		Kind:        mater.Projection,
		Subject:     decision.Version("audience/v1", a.Subject, a.Principal, a.Conversation, a.Purpose, a.Task),
	}
	memAud := a.ToMemoryAudience()
	load := func(_ context.Context, pin string, l mater.Limits) (memory.FirstWakeReading, int, error) {
		fw, err := engine.FirstWake(memAud, pin, memory.FirstWakeOptions{
			MaxBytes: l.MaxBytes,
			MaxItems: l.MaxItems,
		})
		if err != nil {
			return memory.FirstWakeReading{}, 0, err
		}
		if fw.Audience != memAud || fw.Pin != pin || fw.Checkpoint == "" {
			return memory.FirstWakeReading{}, 0, errors.New("ada: missing or mismatched memory wake boundary")
		}
		b, err := json.Marshal(fw)
		return fw, len(b), err
	}
	decide := func(fw memory.FirstWakeReading) (Reading, error) {
		if fw.Build < 1 || fw.Claim == "" || fw.Author == "" {
			return Reading{}, errors.New("ada: incomplete memory first-wake reading")
		}
		if fw.AcceptanceRef != "" && fw.AcceptanceRef == fw.ReviewRef {
			return Reading{}, errors.New("ada: delivery is not a review")
		}
		return Reading{
			Pin:           fw.Pin,
			Checkpoint:    fw.Checkpoint,
			OpenDuty:      fw.OpenDuty,
			Build:         fw.Build,
			Claim:         fw.Claim,
			Author:        fw.Author,
			Supersedes:    fw.Supersedes,
			Acceptance:    fw.Acceptance,
			AcceptanceRef: fw.AcceptanceRef,
			Review:        fw.Review,
			ReviewRef:     fw.ReviewRef,
		}, nil
	}
	return newViewWithOptions(scope, limits, mopts, load, decide)
}
