// Package memory implements a strictly read-only Ada Sui SourceReader adapter
// over github.com/WillBeebe/mater/memory.
//
// It binds and validates Audience BEFORE invoking any upstream Engine,
// SnapshotSource, or PagedSource, excludes fixtures/credentials/raw tool output
// and private reasoning, rejects count-only boundaries, and fails closed with
// wrapped memory.ErrSnapshotDrift + self.DiagPinChanged on any mid-scan epoch,
// boundary, or schema drift.
package memory

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/WillBeebe/ada/self"
	matermem "github.com/WillBeebe/mater/memory"
)

// ToMemoryAudience maps a self.Audience 1:1 to mater/memory.Audience.
func ToMemoryAudience(a self.Audience) matermem.Audience {
	return matermem.Audience{
		Tenant:       a.Tenant,
		Subject:      a.Subject,
		Principal:    a.Principal,
		Conversation: a.Conversation,
		Purpose:      a.Purpose,
		Task:         a.Task,
	}
}

// FromMemoryAudience maps a mater/memory.Audience 1:1 to self.Audience.
func FromMemoryAudience(a matermem.Audience) self.Audience {
	return self.Audience{
		Tenant:       a.Tenant,
		Subject:      a.Subject,
		Principal:    a.Principal,
		Conversation: a.Conversation,
		Purpose:      a.Purpose,
		Task:         a.Task,
	}
}

// ToMemorySubject returns (tenant, subject) matching Engine.Identity.
func ToMemorySubject(s self.Subject) (tenant, subject string) {
	return s.Tenant, s.ID
}

// FromMemorySubject constructs a self.Subject from (tenant, subject).
func FromMemorySubject(tenant, subject string) self.Subject {
	return self.Subject{Tenant: tenant, ID: subject}
}

// SubscribeRevocation attaches directly to engine's memory.RevocationObservable
// when implemented (no double subscription). Returns ok=false if unsupported.
func SubscribeRevocation(engine matermem.Engine, scope self.Audience, onInvalidate func()) (epoch func() uint64, detach func(), ok bool) {
	obs, ok := engine.(matermem.RevocationObservable)
	if !ok || engine == nil {
		return nil, nil, false
	}
	ep, det := obs.SubscribeRevocation(ToMemoryAudience(scope), onInvalidate)
	return ep, det, true
}

// RevocationWatermark computes a durable revocation watermark combining the
// engine's monotonic RevocationEpoch (when observable) with the SHA-256 digest
// of the sorted current revocation IDs so it remains meaningful across restarts.
func RevocationWatermark(engine matermem.Engine) string {
	var ep uint64
	if obs, ok := engine.(matermem.RevocationObservable); ok && engine != nil {
		ep = obs.RevocationEpoch()
	}
	ids := []string{}
	if engine != nil {
		for _, r := range engine.Revocations() {
			ids = append(ids, r.ID)
		}
	}
	sort.Strings(ids)
	ids = slices.Compact(ids)
	raw, _ := json.Marshal(ids)
	sum := sha256.Sum256(raw)
	return fmt.Sprintf("ep:%d:sha256:%s", ep, hex.EncodeToString(sum[:]))
}

// EngineGenerationCut inspects engine's active generation read-only and
// returns a validated self.Cut for audience (without mutating engine state).
func EngineGenerationCut(
	engine matermem.Engine,
	audience self.Audience,
	configRef self.ConfigRef,
	disclosureRevision string,
	asOf time.Time,
) (self.Cut, *matermem.Generation, error) {
	if engine == nil {
		return self.Cut{}, nil, self.NewError(self.DiagUnavailable, "nil memory engine", self.ErrUnavailable)
	}
	if err := audience.Validate(); err != nil {
		return self.Cut{}, nil, err
	}
	et, es := engine.Identity()
	if !audience.MatchesSubject(FromMemorySubject(et, es)) {
		return self.Cut{}, nil, self.NewNotVisibleError()
	}
	gen, ok := engine.ActiveGeneration()
	if !ok {
		return self.Cut{}, nil, self.NewError(self.DiagUnavailable, "no active memory generation", self.ErrUnavailable)
	}
	if gen.Tenant != audience.Tenant || gen.Subject != audience.Subject {
		return self.Cut{}, nil, self.NewNotVisibleError()
	}
	manifestBytes, err := self.CanonicalJSON(gen.Manifest)
	if err != nil {
		return self.Cut{}, nil, self.NewError(self.DiagCorrupt, "canonicalize manifest failed", err)
	}
	cut := self.Cut{
		Subject:                audience.SubjectID(),
		Partition:              audience.PartitionKey(),
		ApprovedManifestDigest: self.DigestBytes(manifestBytes),
		MemoryPin:              gen.Pin,
		PolicyRevision:         engine.PolicyRevision(),
		DisclosureRevision:     disclosureRevision,
		ConfigRef:              configRef,
		AsOf:                   asOf.UTC(),
		SourcePins:             []self.SourcePin{},
		RevocationWatermark:    RevocationWatermark(engine),
	}
	if err := cut.Validate(); err != nil {
		return self.Cut{}, nil, err
	}
	cp := gen
	return cut, &cp, nil
}

// Reader is a read-only self.SourceReader backed by an approved
// mater/memory.SourceManifest, optional mater/memory.Engine identity anchor,
// and SnapshotSource/PagedSource instances.
type Reader struct {
	engine   matermem.Engine
	manifest matermem.SourceManifest
	sources  map[string]matermem.PagedSource
	cursors  map[string]matermem.PageCursor
	pageSize int
}

var _ self.SourceReader = (*Reader)(nil)

// Config configures a read-only Reader. Maps are cloned on construction.
type Config struct {
	Engine   matermem.Engine
	Manifest matermem.SourceManifest
	Sources  map[string]matermem.PagedSource
	Cursors  map[string]matermem.PageCursor
	PageSize int
}

// NewReader validates cfg and returns a read-only Reader.
func NewReader(cfg Config) (*Reader, error) {
	if err := cfg.Manifest.Validate(); err != nil {
		return nil, self.NewError(self.DiagIncompatible, fmt.Sprintf("invalid manifest: %v", err), err)
	}
	if cfg.Engine != nil {
		et, es := cfg.Engine.Identity()
		if et != cfg.Manifest.Tenant || es != cfg.Manifest.Subject {
			return nil, self.NewError(self.DiagConflict, "manifest identity does not match engine identity", self.ErrConflict)
		}
	}
	if cfg.PageSize < 0 {
		return nil, self.NewError(self.DiagIncompatible, "pageSize must be >= 0", self.ErrInvalid)
	}
	ps := cfg.PageSize
	if ps == 0 {
		ps = 64
	}
	srcs := make(map[string]matermem.PagedSource, len(cfg.Sources))
	for k, v := range cfg.Sources {
		if v != nil {
			srcs[k] = v
		}
	}
	curs := make(map[string]matermem.PageCursor, len(cfg.Cursors))
	for k, v := range cfg.Cursors {
		curs[k] = matermem.PageCursor{
			HighWaterSeq: v.HighWaterSeq,
			OpenKeys:     slices.Clone(v.OpenKeys),
		}
	}
	return &Reader{
		engine:   cfg.Engine,
		manifest: cfg.Manifest,
		sources:  srcs,
		cursors:  curs,
		pageSize: ps,
	}, nil
}

// OpenSnapshot verifies audience and manifest binding BEFORE opening any
// upstream SnapshotSource or PagedSource. sourceID may be either
// "<sourceId>@<placement>" or "<sourceId>" when unique in the manifest.
func (r *Reader) OpenSnapshot(ctx context.Context, audience self.Audience, sourceID string, limits self.Limits) (self.SnapshotCut, error) {
	if r == nil {
		return nil, self.NewError(self.DiagUnavailable, "nil memory reader", self.ErrUnavailable)
	}
	if err := ctx.Err(); err != nil {
		return nil, self.NewError(self.DiagUnavailable, "context cancelled", err)
	}
	if err := audience.Validate(); err != nil {
		return nil, err
	}
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	// Enforce identity/audience isolation BEFORE touching any upstream source.
	if audience.Tenant != r.manifest.Tenant || audience.Subject != r.manifest.Subject {
		return nil, self.NewNotVisibleError()
	}
	if r.engine != nil {
		et, es := r.engine.Identity()
		if et != audience.Tenant || es != audience.Subject {
			return nil, self.NewNotVisibleError()
		}
	}
	entry, ok := r.findEntry(sourceID)
	if !ok {
		return nil, self.NewNotVisibleError()
	}
	key := matermem.SourceKey(entry.SourceID, entry.Placement)
	src, ok := r.sources[key]
	if !ok {
		if alt, ok2 := r.sources[entry.SourceID]; ok2 && r.placementCount(entry.SourceID) == 1 {
			src = alt
		} else {
			return nil, self.NewError(self.DiagUnavailable, fmt.Sprintf("source %q unavailable", key), self.ErrUnavailable)
		}
	}
	cursor := r.cursors[key]
	cursor.OpenKeys = slices.Clone(cursor.OpenKeys)
	if ss, ok := src.(matermem.SnapshotSource); ok {
		return openSessionCut(ctx, ss, entry, cursor, audience, limits, r.pageSize)
	}
	return openPagedCut(ctx, src, entry, cursor, audience, limits, r.pageSize)
}

// OpenAll opens snapshots for every registered placement in the manifest and
// returns both the map of SnapshotCuts and the corresponding self.SourcePins.
// On error for a required source, all already-opened cuts are closed.
func (r *Reader) OpenAll(ctx context.Context, audience self.Audience, limits self.Limits) (map[string]self.SnapshotCut, []self.SourcePin, error) {
	if r == nil {
		return nil, nil, self.NewError(self.DiagUnavailable, "nil memory reader", self.ErrUnavailable)
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, self.NewError(self.DiagUnavailable, "context cancelled", err)
	}
	if err := audience.Validate(); err != nil {
		return nil, nil, err
	}
	if err := limits.Validate(); err != nil {
		return nil, nil, err
	}
	if audience.Tenant != r.manifest.Tenant || audience.Subject != r.manifest.Subject {
		return nil, nil, self.NewNotVisibleError()
	}
	if r.engine != nil {
		et, es := r.engine.Identity()
		if et != audience.Tenant || es != audience.Subject {
			return nil, nil, self.NewNotVisibleError()
		}
	}
	entries := slices.Clone(r.manifest.Sources)
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].SourceID != entries[j].SourceID {
			return entries[i].SourceID < entries[j].SourceID
		}
		return entries[i].Placement < entries[j].Placement
	})
	cuts := make(map[string]self.SnapshotCut, len(entries))
	pins := make([]self.SourcePin, 0, len(entries))
	closeAll := func() {
		for _, c := range cuts {
			_ = c.Close()
		}
	}
	for _, entry := range entries {
		key := matermem.SourceKey(entry.SourceID, entry.Placement)
		cut, err := r.OpenSnapshot(ctx, audience, key, limits)
		if err != nil {
			var se *self.SuiError
			if !entry.Required && errors.As(err, &se) && se.Code == self.DiagUnavailable {
				pins = append(pins, unavailablePin(entry))
				continue
			}
			closeAll()
			return nil, nil, err
		}
		cuts[key] = cut
		pins = append(pins, cut.Pin())
	}
	return cuts, pins, nil
}

func (r *Reader) placementCount(sourceID string) int {
	n := 0
	for _, e := range r.manifest.Sources {
		if e.SourceID == sourceID {
			n++
		}
	}
	return n
}

func (r *Reader) findEntry(sourceID string) (matermem.SourceEntry, bool) {
	var matched matermem.SourceEntry
	count := 0
	for _, e := range r.manifest.Sources {
		if matermem.SourceKey(e.SourceID, e.Placement) == sourceID {
			return e, true
		}
		if e.SourceID == sourceID {
			matched = e
			count++
		}
	}
	return matched, count == 1
}

func openSessionCut(
	ctx context.Context,
	ss matermem.SnapshotSource,
	entry matermem.SourceEntry,
	cursor matermem.PageCursor,
	audience self.Audience,
	limits self.Limits,
	defaultPageSize int,
) (*sessionCut, error) {
	sess, err := ss.OpenSnapshot(ctx, entry, cursor)
	if err != nil {
		return nil, mapMemoryErr(err)
	}
	meta := sess.Meta()
	if meta.SourceMissing || meta.Inaccessible {
		_ = sess.Close()
		return nil, self.NewError(self.DiagUnavailable, "snapshot source missing or inaccessible", self.ErrUnavailable)
	}
	if err := meta.Validate(entry); err != nil {
		_ = sess.Close()
		return nil, mapMemoryErr(err)
	}
	schema := meta.Schema
	if schema == "" {
		schema = entry.SchemaFingerprint
	}
	if schema == "" {
		schema = "mater.source/v1"
	}
	pin, err := buildSourcePin(entry, meta.Mode, meta.Boundary, meta.Epoch, schema)
	if err != nil {
		_ = sess.Close()
		return nil, err
	}
	return &sessionCut{
		entry:           entry,
		sess:            sess,
		meta:            meta,
		pinnedSchema:    meta.Schema,
		pin:             pin,
		audience:        audience,
		limits:          limits,
		defaultPageSize: defaultPageSize,
	}, nil
}

type sessionCut struct {
	mu              sync.Mutex
	entry           matermem.SourceEntry
	sess            matermem.SnapshotSession
	meta            matermem.SnapshotMeta
	pinnedSchema    string
	pin             self.SourcePin
	audience        self.Audience
	limits          self.Limits
	defaultPageSize int
	pagesRead       int
	usedBytes       int
	closed          bool
}

func (c *sessionCut) Pin() self.SourcePin {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pin
}

func (c *sessionCut) NextPage(ctx context.Context, cursor string, pageSize int) ([]json.RawMessage, string, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, "", false, self.NewError(self.DiagUnavailable, "snapshot cut closed", self.ErrUnavailable)
	}
	if err := ctx.Err(); err != nil {
		return nil, "", false, self.NewError(self.DiagUnavailable, "context cancelled", err)
	}
	if err := checkMetaDrift(c.meta, c.sess.Meta()); err != nil {
		return nil, "", false, err
	}
	offset, err := parseOffset(cursor)
	if err != nil {
		return nil, "", false, err
	}
	if pageSize <= 0 {
		pageSize = c.defaultPageSize
	}
	if c.entry.MaxPageSize > 0 && pageSize > c.entry.MaxPageSize {
		pageSize = c.entry.MaxPageSize
	}
	page, err := c.sess.ReadPage(ctx, offset, pageSize)
	if err != nil {
		return nil, "", false, mapMemoryErr(err)
	}
	if page.Inaccessible {
		return nil, "", false, self.NewError(self.DiagUnavailable, "snapshot page source inaccessible", self.ErrUnavailable)
	}
	if page.SourceMissing {
		if c.pagesRead > 0 {
			return nil, "", false, self.NewError(self.DiagPinChanged, "snapshot source disappeared mid-scan", fmt.Errorf("%w: source missing at page %d", matermem.ErrSnapshotDrift, c.pagesRead+1))
		}
		return nil, "", false, self.NewError(self.DiagUnavailable, "snapshot page source missing", self.ErrUnavailable)
	}
	c.pagesRead++
	if err := checkPageDrift(c.meta.Boundary, &c.pinnedSchema, c.entry.SchemaFingerprint, page); err != nil {
		return nil, "", false, err
	}
	if err := checkMetaDrift(c.meta, c.sess.Meta()); err != nil {
		return nil, "", false, err
	}
	if len(page.Records) > pageSize {
		return nil, "", false, self.NewError(self.DiagBudgetExceeded, "snapshot page exceeded requested page size", matermem.ErrSnapshotLimitExceeded)
	}
	if page.HasMore && page.NextOffset <= offset {
		return nil, "", false, self.NewError(self.DiagCorrupt, "non-advancing snapshot page offset", self.ErrCorrupt)
	}
	items, err := mapRecords(c.entry, c.audience, page.Records, c.limits, &c.usedBytes)
	if err != nil {
		return nil, "", false, err
	}
	if !page.HasMore {
		if c.entry.SchemaFingerprint != "" && c.pinnedSchema != c.entry.SchemaFingerprint {
			return nil, "", false, self.NewError(self.DiagPinChanged, "missing or mismatched snapshot schema", fmt.Errorf("%w: schema %q != %q", matermem.ErrSnapshotDrift, c.pinnedSchema, c.entry.SchemaFingerprint))
		}
		return items, "", true, nil
	}
	return items, strconv.Itoa(page.NextOffset), false, nil
}

func (c *sessionCut) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	sess := c.sess
	c.mu.Unlock()
	return sess.Close()
}

type pagedCut struct {
	mu              sync.Mutex
	entry           matermem.SourceEntry
	src             matermem.PagedSource
	cursor          matermem.PageCursor
	boundary        string
	schema          string
	pin             self.SourcePin
	audience        self.Audience
	limits          self.Limits
	defaultPageSize int
	firstPage       *matermem.SourcePage
	pagesRead       int
	usedBytes       int
	closed          bool
}

func openPagedCut(
	ctx context.Context,
	src matermem.PagedSource,
	entry matermem.SourceEntry,
	cursor matermem.PageCursor,
	audience self.Audience,
	limits self.Limits,
	defaultPageSize int,
) (*pagedCut, error) {
	ps := defaultPageSize
	if entry.MaxPageSize > 0 && entry.MaxPageSize < ps {
		ps = entry.MaxPageSize
	}
	page, err := src.ReadPage(ctx, entry, cursor, 0, ps)
	if err != nil {
		return nil, mapMemoryErr(err)
	}
	if page.SourceMissing || page.Inaccessible {
		return nil, self.NewError(self.DiagUnavailable, "paged source missing or inaccessible", self.ErrUnavailable)
	}
	if matermem.IsCountOnlyBoundary(page.ReadBoundary) {
		return nil, self.NewError(self.DiagIncompatible, fmt.Sprintf("count-only boundary %q rejected", page.ReadBoundary), matermem.ErrInvalidSnapshot)
	}
	if entry.SchemaFingerprint != "" && page.Schema != "" && page.Schema != entry.SchemaFingerprint {
		return nil, self.NewError(self.DiagPinChanged, "paged source schema mismatch", fmt.Errorf("%w: %s != %s", matermem.ErrSnapshotDrift, page.Schema, entry.SchemaFingerprint))
	}
	schema := page.Schema
	if schema == "" {
		schema = entry.SchemaFingerprint
	}
	if schema == "" {
		schema = "mater.source/v1"
	}
	pin, err := buildSourcePin(entry, matermem.SourceModeReplacement, page.ReadBoundary, "", schema)
	if err != nil {
		return nil, err
	}
	return &pagedCut{
		entry:           entry,
		src:             src,
		cursor:          cursor,
		boundary:        page.ReadBoundary,
		schema:          page.Schema,
		pin:             pin,
		audience:        audience,
		limits:          limits,
		defaultPageSize: ps,
		firstPage:       &page,
	}, nil
}

func (c *pagedCut) Pin() self.SourcePin {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pin
}

func (c *pagedCut) NextPage(ctx context.Context, cursor string, pageSize int) ([]json.RawMessage, string, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, "", false, self.NewError(self.DiagUnavailable, "paged cut closed", self.ErrUnavailable)
	}
	if err := ctx.Err(); err != nil {
		return nil, "", false, self.NewError(self.DiagUnavailable, "context cancelled", err)
	}
	offset, err := parseOffset(cursor)
	if err != nil {
		return nil, "", false, err
	}
	if pageSize <= 0 {
		pageSize = c.defaultPageSize
	}
	if c.entry.MaxPageSize > 0 && pageSize > c.entry.MaxPageSize {
		pageSize = c.entry.MaxPageSize
	}
	var page matermem.SourcePage
	if offset == 0 && c.firstPage != nil && pageSize == c.defaultPageSize {
		page = *c.firstPage
		c.firstPage = nil
	} else {
		c.firstPage = nil
		page, err = c.src.ReadPage(ctx, c.entry, c.cursor, offset, pageSize)
		if err != nil {
			return nil, "", false, mapMemoryErr(err)
		}
		if page.Inaccessible {
			return nil, "", false, self.NewError(self.DiagUnavailable, "paged source inaccessible", self.ErrUnavailable)
		}
		if page.SourceMissing {
			if c.pagesRead > 0 {
				return nil, "", false, self.NewError(self.DiagPinChanged, "paged source disappeared mid-scan", fmt.Errorf("%w: source missing at page %d", matermem.ErrSnapshotDrift, c.pagesRead+1))
			}
			return nil, "", false, self.NewError(self.DiagUnavailable, "paged source missing", self.ErrUnavailable)
		}
	}
	c.pagesRead++
	if err := checkPageDrift(c.boundary, &c.schema, c.entry.SchemaFingerprint, page); err != nil {
		return nil, "", false, err
	}
	if len(page.Records) > pageSize {
		return nil, "", false, self.NewError(self.DiagBudgetExceeded, "paged source exceeded requested page size", matermem.ErrSnapshotLimitExceeded)
	}
	if page.HasMore && page.NextOffset <= offset {
		return nil, "", false, self.NewError(self.DiagCorrupt, "non-advancing paged offset", self.ErrCorrupt)
	}
	items, err := mapRecords(c.entry, c.audience, page.Records, c.limits, &c.usedBytes)
	if err != nil {
		return nil, "", false, err
	}
	if !page.HasMore {
		if c.entry.SchemaFingerprint != "" && c.schema != c.entry.SchemaFingerprint {
			return nil, "", false, self.NewError(self.DiagPinChanged, "missing or mismatched paged schema", fmt.Errorf("%w: schema %q != %q", matermem.ErrSnapshotDrift, c.schema, c.entry.SchemaFingerprint))
		}
		return items, "", true, nil
	}
	return items, strconv.Itoa(page.NextOffset), false, nil
}

func (c *pagedCut) Close() error {
	c.mu.Lock()
	c.closed = true
	c.firstPage = nil
	c.mu.Unlock()
	return nil
}

func checkMetaDrift(want, got matermem.SnapshotMeta) error {
	if want.Boundary != got.Boundary ||
		want.Epoch != got.Epoch ||
		want.Schema != got.Schema ||
		want.Mode != got.Mode ||
		want.SourceID != got.SourceID ||
		want.Placement != got.Placement ||
		want.SourceMissing != got.SourceMissing ||
		want.Inaccessible != got.Inaccessible {
		return self.NewError(self.DiagPinChanged, "snapshot metadata drifted mid-scan", fmt.Errorf("%w: boundary/epoch/schema/availability changed", matermem.ErrSnapshotDrift))
	}
	return nil
}

func checkPageDrift(wantBoundary string, pinnedSchema *string, entrySchema string, page matermem.SourcePage) error {
	if page.ReadBoundary != "" {
		if matermem.IsCountOnlyBoundary(page.ReadBoundary) {
			return self.NewError(self.DiagIncompatible, "snapshot page emitted count-only boundary", matermem.ErrInvalidSnapshot)
		}
		if page.ReadBoundary != wantBoundary {
			return self.NewError(self.DiagPinChanged, "snapshot boundary drifted mid-page", fmt.Errorf("%w: boundary %q != %q", matermem.ErrSnapshotDrift, page.ReadBoundary, wantBoundary))
		}
	}
	if page.Schema != "" {
		if entrySchema != "" && page.Schema != entrySchema {
			return self.NewError(self.DiagPinChanged, "snapshot schema drifted from manifest", fmt.Errorf("%w: schema %q != %q", matermem.ErrSnapshotDrift, page.Schema, entrySchema))
		}
		if *pinnedSchema == "" {
			*pinnedSchema = page.Schema
		} else if page.Schema != *pinnedSchema {
			return self.NewError(self.DiagPinChanged, "snapshot schema drifted mid-page", fmt.Errorf("%w: schema %q != %q", matermem.ErrSnapshotDrift, page.Schema, *pinnedSchema))
		}
	}
	return nil
}

func mapMemoryErr(err error) error {
	if errors.Is(err, matermem.ErrSnapshotDrift) {
		return self.NewError(self.DiagPinChanged, "snapshot drifted", err)
	}
	if errors.Is(err, matermem.ErrInvalidSnapshot) {
		return self.NewError(self.DiagIncompatible, "invalid snapshot", err)
	}
	if errors.Is(err, matermem.ErrSnapshotLimitExceeded) {
		return self.NewError(self.DiagBudgetExceeded, "snapshot limit exceeded", err)
	}
	return self.NewError(self.DiagUnavailable, "memory source error", err)
}

func buildSourcePin(entry matermem.SourceEntry, mode matermem.SourceMode, boundary, epoch, schema string) (self.SourcePin, error) {
	dig, err := self.DomainDigest(self.DomainSourcePin, self.SchemaVersion, struct {
		SourceID  string `json:"sourceId"`
		Placement string `json:"placement"`
		Lineage   string `json:"lineage"`
		Role      string `json:"role"`
		Mode      string `json:"mode"`
		Boundary  string `json:"boundary"`
		Epoch     string `json:"epoch,omitempty"`
		Schema    string `json:"schema"`
	}{entry.SourceID, entry.Placement, entry.Lineage, string(entry.Role), string(mode), boundary, epoch, schema})
	if err != nil {
		return self.SourcePin{}, err
	}
	pin := self.SourcePin{
		SourceID:  entry.SourceID,
		Placement: entry.Placement,
		Lineage:   entry.Lineage,
		Role:      string(entry.Role),
		Schema:    schema,
		Epoch:     epoch,
		Boundary:  boundary,
		Revision:  boundary,
		Digest:    dig,
		Required:  entry.Required,
		Coverage:  self.CoverageComplete,
	}
	return pin, pin.Validate()
}

func unavailablePin(entry matermem.SourceEntry) self.SourcePin {
	schema := entry.SchemaFingerprint
	if schema == "" {
		schema = "mater.source/v1"
	}
	boundary := "rev:unavailable"
	dig, _ := self.DomainDigest(self.DomainSourcePin, self.SchemaVersion, []string{entry.SourceID, entry.Placement, boundary})
	return self.SourcePin{
		SourceID:  entry.SourceID,
		Placement: entry.Placement,
		Lineage:   entry.Lineage,
		Role:      string(entry.Role),
		Schema:    schema,
		Boundary:  boundary,
		Revision:  boundary,
		Digest:    dig,
		Required:  entry.Required,
		Coverage:  self.CoverageUnavailable,
	}
}

func parseOffset(cursor string) (int, error) {
	if cursor == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(cursor)
	if err != nil || n < 0 {
		return 0, self.NewError(self.DiagCorrupt, fmt.Sprintf("invalid cursor %q", cursor), self.ErrCorrupt)
	}
	return n, nil
}

func matchesAudience(rec matermem.SourceRecord, aud self.Audience) bool {
	return rec.Tenant == aud.Tenant &&
		rec.Subject == aud.Subject &&
		rec.Principal == aud.Principal &&
		rec.Conversation == aud.Conversation &&
		rec.Purpose == aud.Purpose &&
		rec.Task == aud.Task
}

func mapRecords(entry matermem.SourceEntry, aud self.Audience, records []matermem.SourceRecord, limits self.Limits, usedBytes *int) ([]json.RawMessage, error) {
	out := make([]json.RawMessage, 0, len(records))
	for _, rec := range records {
		if rec.Fixture || rec.HasCredentials || rec.RawToolOutput || rec.PrivateReasoning {
			continue
		}
		if !matchesAudience(rec, aud) {
			continue
		}
		labels := slices.Clone(rec.AccessLabels)
		if labels == nil {
			labels = []string{}
		}
		sort.Strings(labels)
		bodyObj := struct {
			Author           string            `json:"author"`
			Attribution      string            `json:"attribution"`
			Title            string            `json:"title,omitempty"`
			Body             string            `json:"body"`
			ClaimRef         string            `json:"claimRef,omitempty"`
			Supersedes       string            `json:"supersedes,omitempty"`
			CorrectionGround string            `json:"correctionGround,omitempty"`
			Build            int               `json:"build,omitempty"`
			Verifier         string            `json:"verifier,omitempty"`
			Verdict          string            `json:"verdict,omitempty"`
			Veto             bool              `json:"veto,omitempty"`
			VetoReason       string            `json:"vetoReason,omitempty"`
			OpenQuestion     string            `json:"openQuestion,omitempty"`
			RelationTarget   string            `json:"relationTarget,omitempty"`
			RelationKind     string            `json:"relationKind,omitempty"`
			AccessLabels     []string          `json:"accessLabels"`
			Metadata         map[string]string `json:"metadata,omitempty"`
		}{
			Author:           rec.Author,
			Attribution:      string(rec.Attribution),
			Title:            rec.Title,
			Body:             rec.Body,
			ClaimRef:         rec.ClaimRef,
			Supersedes:       rec.Supersedes,
			CorrectionGround: rec.CorrectionGround,
			Build:            rec.Build,
			Verifier:         rec.Verifier,
			Verdict:          rec.Verdict,
			Veto:             rec.Veto,
			VetoReason:       rec.VetoReason,
			OpenQuestion:     rec.OpenQuestion,
			RelationTarget:   rec.RelationTarget,
			RelationKind:     rec.RelationKind,
			AccessLabels:     labels,
			Metadata:         rec.Metadata,
		}
		canonBody, err := self.CanonicalJSON(bodyObj)
		if err != nil {
			return nil, err
		}
		if (rec.SourceID != "" && rec.SourceID != entry.SourceID) ||
			(rec.Placement != "" && rec.Placement != entry.Placement) ||
			(rec.Lineage != "" && rec.Lineage != entry.Lineage) ||
			(rec.Role != "" && rec.Role != entry.Role) {
			return nil, self.NewError(self.DiagConflict, "record source identity or role disagrees with manifest entry", self.ErrConflict)
		}
		role := string(entry.Role)
		ir := self.IngestedRecord{
			SourceID:   entry.SourceID,
			Placement:  entry.Placement,
			Lineage:    entry.Lineage,
			Role:       role,
			RecordKey:  rec.RecordKey,
			LogicalID:  rec.LogicalID,
			Version:    self.Uint64Str(rec.Version),
			Seq:        self.Uint64Str(rec.Seq),
			Status:     string(rec.Status),
			BodyDigest: self.DigestBytes(canonBody),
			Body:       canonBody,
			Lossy:      rec.Lossy,
			Supersedes: rec.Supersedes,
		}
		raw, err := self.CanonicalJSON(ir)
		if err != nil {
			return nil, err
		}
		*usedBytes += len(raw)
		if limits.MaxSourceBytes > 0 && *usedBytes > limits.MaxSourceBytes {
			return nil, self.NewError(self.DiagBudgetExceeded, "adapter record bytes exceed maxSourceBytes", self.ErrBudgetExceeded)
		}
		out = append(out, raw)
	}
	return out, nil
}
