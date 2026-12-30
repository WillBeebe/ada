package adacli

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/ada/self"
)

const selfCLIVersion = "sui.cli/v1"

// selfCLIOptions configures read-only Ada Sui operator inspection.
// EnableSelf defaults to false (dark by default). Open must be supplied by the
// trusted host with an already-authenticated audience and binding; no flag may
// substitute a principal, tenant, or subject.
type selfCLIOptions struct {
	EnableSelf           bool
	EnableSelfDev        bool
	EnableSelfReflection bool
	JSON                 bool
	Open                 func(ctx context.Context) (*selfCLISession, error)
	OpenWithOptions      func(ctx context.Context, opts selfCLIOptions) (*selfCLISession, error)
}

// selfCLISession holds the host-authenticated, strictly read-only inspection
// handles supplied to runSelfArgs.
type selfCLISession struct {
	Host           *self.SelfHost
	Reader         *self.SelfReader
	Explainer      *self.SelfExplainer
	Binding        self.ReadingBinding
	Ledger         self.LiveLedgerSnapshot
	LedgerIsolated bool
	HostState      *self.HostState
	Limits         self.Limits
	Close          func() error
}

type selfCLIBoundary struct {
	Audience            self.Audience       `json:"audience"`
	Partition           string              `json:"partition"`
	Profile             self.ReadingProfile `json:"profile"`
	GenerationID        string              `json:"generationId"`
	MemoryPin           string              `json:"memoryPin"`
	PolicyRevision      string              `json:"policyRevision"`
	DisclosureRevision  string              `json:"disclosureRevision"`
	RevocationWatermark string              `json:"revocationWatermark"`
	LedgerCheckpoint    string              `json:"ledgerCheckpoint"`
	ConfigRefID         string              `json:"configRefId"`
	ConfigRefRevision   string              `json:"configRefRevision"`
	HostStateRevision   string              `json:"hostStateRevision"`
	ValidUntil          string              `json:"validUntil"`
}

// selfCLIOutput is the single canonical output struct for `ada self`.
// Both `--json` and human-readable text render strictly from this value.
type selfCLIOutput struct {
	Schema      int                     `json:"schema"`
	Version     string                  `json:"version"`
	Command     string                  `json:"command"`
	Boundary    selfCLIBoundary         `json:"boundary"`
	Permission  string                  `json:"permission"`
	Truncated   bool                    `json:"truncated"`
	Unavailable []self.SourceCoverage   `json:"unavailable"`
	Notes       []string                `json:"notes"`
	Reading     *self.Reading           `json:"reading,omitempty"`
	Items       []self.ReadingItem      `json:"items,omitempty"`
	Why         *self.WhyResult         `json:"why,omitempty"`
	Evidence    *self.EvidenceTree      `json:"evidence,omitempty"`
	Diff        *self.VisibleDiff       `json:"diff,omitempty"`
	History     *self.CapabilityHistory `json:"history,omitempty"`
	Coverage    *self.CoverageResult    `json:"coverage,omitempty"`
	Conflicts   *self.ConflictResult    `json:"conflicts,omitempty"`
	Simulate    *self.Counterfactual    `json:"simulate,omitempty"`
	Development *self.DevelopmentResult `json:"development,omitempty"`
	Questions   *self.QuestionResult    `json:"questions,omitempty"`
}

type selfStringListFlag []string

func (f *selfStringListFlag) String() string { return strings.Join(*f, ",") }
func (f *selfStringListFlag) Set(v string) error {
	v = strings.TrimSpace(v)
	if v == "" {
		return fmt.Errorf("flag value must not be empty")
	}
	*f = append(*f, v)
	return nil
}

type selfParsedArgs struct {
	subcmd        string
	pos           []string
	capability    string
	gens          selfStringListFlag
	revision      string
	digest        string
	withoutModel  selfStringListFlag
	withoutSource selfStringListFlag
	withoutCap    selfStringListFlag
}

func bindSelfFlags(fs *flag.FlagSet, o *selfCLIOptions) {
	fs.BoolVar(&o.EnableSelf, "enable-self", o.EnableSelf, "enable read-only Ada Sui self inspection (default false)")
	fs.BoolVar(&o.EnableSelfDev, "enable-self-dev", o.EnableSelfDev, "enable optional read-only development inspection (requires -enable-self, default false)")
	fs.BoolVar(&o.EnableSelfReflection, "enable-self-reflection", o.EnableSelfReflection, "enable optional read-only reflection question inspection (requires -enable-self, default false)")
	fs.BoolVar(&o.JSON, "json", o.JSON, "emit canonical deterministic JSON output")
}

// runSelfArgs is the single read-only entry helper for Q0 to wire `ada self`
// into main.go. It stays dark unless opts.EnableSelf (or -enable-self) is true,
// never triggers repair, and never widens or substitutes caller scope.
func runSelfArgs(ctx context.Context, out io.Writer, opts selfCLIOptions, args []string) error {
	parsed, err := parseSelfArgs(&opts, args)
	if err != nil {
		return err
	}
	if !opts.EnableSelf {
		return self.NewError(self.DiagUnavailable, "self inspection is disabled (pass -enable-self)", self.ErrUnavailable)
	}
	if err := validateSelfArgs(parsed); err != nil {
		return err
	}
	var sess *selfCLISession
	switch {
	case opts.OpenWithOptions != nil:
		sess, err = opts.OpenWithOptions(ctx, opts)
	case opts.Open != nil:
		sess, err = opts.Open(ctx)
	default:
		return self.NewError(self.DiagUnavailable, "self inspection requires a host-authenticated read-only session", self.ErrUnavailable)
	}
	if err != nil {
		return err
	}
	if sess != nil && sess.Close != nil {
		defer func() { _ = sess.Close() }()
	}
	if sess == nil || sess.Reader == nil || sess.Explainer == nil {
		return self.NewError(self.DiagUnavailable, "self inspection session is incomplete", self.ErrUnavailable)
	}

	payload, err := executeSelfCommand(ctx, sess, parsed)
	if err != nil {
		return err
	}
	if payload.Unavailable == nil {
		payload.Unavailable = []self.SourceCoverage{}
	}
	if payload.Notes == nil {
		payload.Notes = []string{}
	}
	if opts.JSON {
		raw, err := self.CanonicalJSON(payload)
		if err != nil {
			return err
		}
		_, err = out.Write(append(raw, '\n'))
		return err
	}
	_, err = io.WriteString(out, renderSelfHuman(payload))
	return err
}

func parseSelfArgs(opts *selfCLIOptions, args []string) (selfParsedArgs, error) {
	var p selfParsedArgs
	fs := flag.NewFlagSet("self", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	bindSelfFlags(fs, opts)
	fs.StringVar(&p.capability, "capability", "", "capability name for self history")
	fs.Var(&p.gens, "gen", "generation ID filter (repeatable for self history)")
	fs.StringVar(&p.revision, "revision", "", "optional claim revision for self explain")
	fs.StringVar(&p.digest, "digest", "", "optional claim digest for self explain")
	fs.Var(&p.withoutModel, "without-model", "model profile ID to remove in self simulate (repeatable)")
	fs.Var(&p.withoutSource, "without-source", "source ID to remove in self simulate (repeatable)")
	fs.Var(&p.withoutCap, "without-capability", "capability ID to remove in self simulate (repeatable)")

	var allPos []string
	rest := args
	for len(rest) > 0 {
		if rest[0] == "--" {
			allPos = append(allPos, rest[1:]...)
			break
		}
		if err := fs.Parse(rest); err != nil {
			return p, fmt.Errorf("self: %w", err)
		}
		rem := fs.Args()
		if len(rem) == 0 {
			break
		}
		allPos = append(allPos, rem[0])
		rest = rem[1:]
	}
	if len(allPos) > 0 {
		p.subcmd = strings.TrimSpace(allPos[0])
		p.pos = allPos[1:]
	}
	return p, nil
}

func validateSelfArgs(p selfParsedArgs) error {
	noSimFlags := len(p.withoutModel) == 0 && len(p.withoutSource) == 0 && len(p.withoutCap) == 0
	noExplainFlags := p.revision == "" && p.digest == ""
	rejectUnused := func(allowCap, allowGen, allowExplain, allowSim bool) error {
		if (!allowCap && p.capability != "") || (!allowGen && len(p.gens) > 0) ||
			(!allowExplain && !noExplainFlags) || (!allowSim && !noSimFlags) {
			return fmt.Errorf("self %s: unsupported flag for subcommand", p.subcmd)
		}
		return nil
	}
	switch p.subcmd {
	case "", "identity", "capabilities", "commitments", "limitations", "questions", "development":
		if len(p.pos) != 0 {
			return fmt.Errorf("self %s: unexpected arguments %v", p.subcmd, p.pos)
		}
		return rejectUnused(false, false, false, false)
	case "why":
		if len(p.pos) != 1 {
			return fmt.Errorf("self why: expected exactly 1 target ref")
		}
		return rejectUnused(false, false, false, false)
	case "explain":
		if len(p.pos) != 1 {
			return fmt.Errorf("self explain: expected exactly 1 claim id")
		}
		if (p.revision == "") != (p.digest == "") {
			return fmt.Errorf("self explain: -revision and -digest must be provided together")
		}
		return rejectUnused(false, false, true, false)
	case "diff":
		if len(p.pos) != 2 {
			return fmt.Errorf("self diff: expected exactly 2 generation ids (<left> <right>)")
		}
		return rejectUnused(false, false, false, false)
	case "history":
		if len(p.pos) != 0 || strings.TrimSpace(p.capability) == "" {
			return fmt.Errorf("self history: requires -capability <id> and no positional args")
		}
		return rejectUnused(true, true, false, false)
	case "coverage", "conflicts":
		if len(p.pos) != 0 || len(p.gens) > 1 {
			return fmt.Errorf("self %s: accepts at most one -gen flag and no positional args", p.subcmd)
		}
		return rejectUnused(false, true, false, false)
	case "simulate":
		if len(p.pos) != 0 || noSimFlags {
			return fmt.Errorf("self simulate: requires at least one of -without-model, -without-source, or -without-capability")
		}
		return rejectUnused(false, false, false, true)
	default:
		return fmt.Errorf("self: unknown subcommand %q", p.subcmd)
	}
}

func makeBoundary(b self.ReadingBinding) selfCLIBoundary {
	return selfCLIBoundary{
		Audience: b.Audience, Partition: b.Audience.PartitionKey(), Profile: b.Profile,
		GenerationID: b.GenerationID, MemoryPin: b.MemoryPin, PolicyRevision: b.PolicyRevision,
		DisclosureRevision: b.DisclosureRevision, RevocationWatermark: b.RevocationWatermark,
		LedgerCheckpoint: b.LedgerCheckpoint, ConfigRefID: b.CurrentConfigRef.ID,
		ConfigRefRevision: b.CurrentConfigRef.Revision, HostStateRevision: b.HostStateRevision,
		ValidUntil: b.ValidUntil.UTC().Format(time.RFC3339Nano),
	}
}

func readForProfile(ctx context.Context, sess *selfCLISession, prof self.ReadingProfile) (self.Reading, self.ReadingBinding, error) {
	bind := sess.Binding
	bind.Profile = prof
	req := self.ReadRequest{Binding: bind, HostState: sess.HostState, LedgerIsolated: sess.LedgerIsolated, Limits: sess.Limits}
	if sess.Ledger.Checkpoint != "" {
		l := sess.Ledger.Clone()
		req.Ledger = &l
	}
	pr, err := sess.Reader.ReadPrepared(ctx, req)
	return pr.Reading, pr.Reading.Binding, err
}

func executeSelfCommand(ctx context.Context, sess *selfCLISession, p selfParsedArgs) (selfCLIOutput, error) {
	cmdName := p.subcmd
	if cmdName == "" {
		cmdName = "self"
	}
	res := selfCLIOutput{
		Schema:      self.SchemaVersion,
		Version:     selfCLIVersion,
		Command:     cmdName,
		Boundary:    makeBoundary(sess.Binding),
		Permission:  self.PermissionRecheckRequired,
		Unavailable: []self.SourceCoverage{},
		Notes:       []string{},
	}
	readFiltered := func(prof self.ReadingProfile, keep func(self.ReadingItem) bool, notes ...string) error {
		rd, bind, err := readForProfile(ctx, sess, prof)
		if err != nil {
			return err
		}
		res.Boundary, res.Unavailable, res.Truncated = makeBoundary(bind), rd.Unavailable, rd.TruncatedOptional
		if keep == nil {
			res.Reading = &rd
		} else {
			res.Items = filterReadingItems(rd, keep)
		}
		res.Notes = append(res.Notes, notes...)
		return nil
	}
	pickGen := func() string {
		if len(p.gens) == 1 {
			return p.gens[0]
		}
		return ""
	}
	switch p.subcmd {
	case "":
		return res, readFiltered(self.ReadingProfileWake, nil, "commitments: consult current ledger")
	case "identity":
		return res, readFiltered(self.ReadingProfileIdentity, func(it self.ReadingItem) bool { return it.Facet == self.FacetIdentity })
	case "capabilities":
		prof := self.ReadingProfileTask
		if sess.Binding.Audience.Task == "" {
			prof = self.ReadingProfileReflection
		}
		return res, readFiltered(prof, func(it self.ReadingItem) bool { return it.Facet == self.FacetCapabilities })
	case "commitments":
		prof := self.ReadingProfileTask
		if sess.Binding.Audience.Task == "" {
			prof = self.ReadingProfileWake
		}
		return res, readFiltered(prof, func(it self.ReadingItem) bool {
			return it.Facet == self.FacetIntentions || it.Facet == self.FacetOperations
		}, "commitments: consult current ledger")
	case "limitations":
		return res, readFiltered(self.ReadingProfileReflection, hasLimitationItem)
	case "questions":
		var qr self.QuestionResult
		var err error
		if sess.Host != nil {
			qr, err = sess.Host.Questions(ctx, sess.Binding, sess.Limits)
		} else {
			qr, err = sess.Explainer.Questions(ctx, sess.Binding, sess.Limits)
		}
		if err != nil {
			return res, err
		}
		res.Questions = &qr
	case "development":
		var dr self.DevelopmentResult
		var err error
		if sess.Host != nil {
			dr, err = sess.Host.Development(ctx, sess.Binding, sess.Limits)
		} else {
			dr, err = sess.Explainer.Development(ctx, sess.Binding, sess.Limits)
		}
		if err != nil {
			return res, err
		}
		res.Development = &dr
		if dr.Coverage.Status != self.CoverageComplete {
			res.Unavailable = []self.SourceCoverage{dr.Coverage}
		}
	case "why":
		wr, err := sess.Explainer.Why(ctx, sess.Binding, p.pos[0], sess.Limits)
		if err != nil {
			return res, err
		}
		res.Why = &wr
	case "explain":
		if p.revision != "" && p.digest != "" {
			ref := self.Ref{ID: p.pos[0], Revision: p.revision, Digest: self.Digest(p.digest), ScopeRef: sess.Binding.Audience.PartitionKey()}
			tr, err := sess.Explainer.Explain(ctx, sess.Binding, ref, sess.Limits)
			if err != nil {
				return res, err
			}
			res.Evidence = &tr
		} else {
			wr, err := sess.Explainer.Why(ctx, sess.Binding, p.pos[0], sess.Limits)
			if err != nil || wr.Kind != "claim" || wr.Evidence == nil {
				if err != nil {
					return res, err
				}
				return res, self.NewNotVisibleError()
			}
			res.Evidence = wr.Evidence
		}
	case "diff":
		df, err := sess.Explainer.Compare(ctx, sess.Binding, p.pos[0], p.pos[1], sess.Limits)
		if err != nil {
			return res, err
		}
		res.Diff = &df
		res.Notes = []string{"live permissions: not part of this comparison"}
	case "history":
		hr, err := sess.Explainer.History(ctx, sess.Binding, p.capability, []string(p.gens), sess.Limits)
		if err != nil {
			return res, err
		}
		res.History = &hr
		res.Truncated = hr.Truncated
	case "coverage":
		cr, err := sess.Explainer.Coverage(ctx, sess.Binding, pickGen(), sess.Limits)
		if err != nil {
			return res, err
		}
		res.Coverage, res.Unavailable = &cr, cr.Unavailable
	case "conflicts":
		cr, err := sess.Explainer.Conflicts(ctx, sess.Binding, pickGen(), sess.Limits)
		if err != nil {
			return res, err
		}
		res.Conflicts = &cr
		for _, c := range cr.Coverage {
			if c.Status != self.CoverageComplete {
				res.Unavailable = append(res.Unavailable, c)
			}
		}
	case "simulate":
		removed := slices.Concat([]string(p.withoutModel), []string(p.withoutSource), []string(p.withoutCap))
		cf, err := sess.Explainer.Simulate(ctx, sess.Binding, removed, sess.Limits)
		if err != nil {
			return res, err
		}
		res.Simulate = &cf
	}
	return res, nil
}

func hasLimitationItem(it self.ReadingItem) bool {
	if strings.Contains(it.Kind, "limit") {
		return true
	}
	var p struct {
		Predicate   string            `json:"predicate"`
		Limitations []json.RawMessage `json:"limitations"`
	}
	if err := json.Unmarshal(it.Payload, &p); err != nil {
		return false
	}
	return (it.Facet == self.FacetCapabilities && len(p.Limitations) > 0) ||
		(it.Facet == self.FacetKnowledge && p.Predicate == "strategy.limited")
}

func filterReadingItems(rd self.Reading, keep func(self.ReadingItem) bool) []self.ReadingItem {
	out := make([]self.ReadingItem, 0)
	for _, list := range [][]self.ReadingItem{rd.Required, rd.Optional} {
		for _, it := range list {
			if keep(it) {
				out = append(out, it)
			}
		}
	}
	return out
}

// renderSelfHuman formats deterministic human-readable text strictly from o.
func renderSelfHuman(o selfCLIOutput) string {
	var b strings.Builder
	fmt.Fprintf(&b, "command: %s (%s schema=%d)\n", o.Command, o.Version, o.Schema)
	fmt.Fprintf(&b, "audience: tenant=%s subject=%s principal=%s conversation=%s purpose=%s task=%s partition=%s\n",
		o.Boundary.Audience.Tenant, o.Boundary.Audience.Subject, o.Boundary.Audience.Principal,
		o.Boundary.Audience.Conversation, o.Boundary.Audience.Purpose, o.Boundary.Audience.Task, o.Boundary.Partition)
	fmt.Fprintf(&b, "boundary: gen=%s pin=%s policy=%s disclosure=%s wm=%s ledger=%s config=%s@%s profile=%s validUntil=%s\n",
		o.Boundary.GenerationID, o.Boundary.MemoryPin, o.Boundary.PolicyRevision, o.Boundary.DisclosureRevision,
		o.Boundary.RevocationWatermark, o.Boundary.LedgerCheckpoint, o.Boundary.ConfigRefID, o.Boundary.ConfigRefRevision,
		o.Boundary.Profile, o.Boundary.ValidUntil)
	fmt.Fprintf(&b, "permission: %s\n", o.Permission)
	fmt.Fprintf(&b, "truncated: %t\n", o.Truncated)

	switch {
	case o.Reading != nil:
		writeReadingItems(&b, "required", o.Reading.Required)
		writeReadingItems(&b, "optional", o.Reading.Optional)
	case o.Why != nil:
		fmt.Fprintf(&b, "why: target=%s kind=%s gen=%s\n", o.Why.Target, o.Why.Kind, o.Why.GenerationID)
		fmt.Fprintf(&b, "summary: %s\n", o.Why.Summary)
		for _, r := range o.Why.Reasons {
			fmt.Fprintf(&b, "  reason: %s\n", r)
		}
		for _, cf := range o.Why.Conflicts {
			fmt.Fprintf(&b, "  conflict: %s (%s/%s): %s\n", cf.ID, cf.Facet, cf.Kind, cf.Reason)
		}
		if o.Why.Evidence != nil {
			writeEvidenceTree(&b, *o.Why.Evidence, 1)
		}
	case o.Evidence != nil:
		writeEvidenceTree(&b, *o.Evidence, 0)
	case o.Diff != nil:
		fmt.Fprintf(&b, "diff: %s -> %s (%d entries)\n", o.Diff.LeftGenerationID, o.Diff.RightGenerationID, len(o.Diff.Entries))
		for _, e := range o.Diff.Entries {
			fmt.Fprintf(&b, "  %s %s %s\n", e.Op, e.Facet, e.Path)
			if len(e.Before) > 0 {
				fmt.Fprintf(&b, "    before: %s\n", compactRaw(e.Before))
			}
			if len(e.After) > 0 {
				fmt.Fprintf(&b, "    after: %s\n", compactRaw(e.After))
			}
		}
	case o.History != nil:
		fmt.Fprintf(&b, "history: capability=%s (%d entries)\n", o.History.Capability, len(o.History.Entries))
		for _, e := range o.History.Entries {
			r := e.Entry.Reading
			fmt.Fprintf(&b, "  %s seq=%s config=%s@%s avail=%s perm=%s comp=%s afford=%s fit=%s\n",
				e.GenerationID, e.Sequence, e.ConfigRef.ID, e.ConfigRef.Revision,
				r.Availability, r.Permission, r.Competence, r.Affordability, r.Fit)
		}
	case o.Coverage != nil:
		fmt.Fprintf(&b, "coverage: gen=%s\n", o.Coverage.GenerationID)
		for _, c := range o.Coverage.GenerationCoverage {
			writeCoverageLine(&b, "  gen", c)
		}
		facets := make([]string, 0, len(o.Coverage.FacetCoverage))
		for k := range o.Coverage.FacetCoverage {
			facets = append(facets, string(k))
		}
		sort.Strings(facets)
		for _, fk := range facets {
			for _, c := range o.Coverage.FacetCoverage[self.FacetKind(fk)] {
				writeCoverageLine(&b, "  facet:"+fk, c)
			}
		}
	case o.Conflicts != nil:
		fmt.Fprintf(&b, "conflicts: gen=%s count=%d disputed=%d\n", o.Conflicts.GenerationID, len(o.Conflicts.Conflicts), len(o.Conflicts.DisputedClaims))
		for _, cf := range o.Conflicts.Conflicts {
			fmt.Fprintf(&b, "  %s (%s/%s): %s\n", cf.ID, cf.Facet, cf.Kind, cf.Reason)
		}
		for _, dc := range o.Conflicts.DisputedClaims {
			fmt.Fprintf(&b, "  disputed: %s@%s predicate=%s finding=%s\n", dc.ID, dc.Revision, dc.Predicate, dc.Finding)
		}
	case o.Simulate != nil:
		s := o.Simulate
		fmt.Fprintf(&b, "simulate: base=%s headWrites=%s\n", s.BaseGenerationID, s.HeadWrites)
		fmt.Fprintf(&b, "  removed: %s\n", joinOrNone(s.RemovedRefs))
		fmt.Fprintf(&b, "  unaffected: %s\n", joinOrNone(s.Unaffected))
		fmt.Fprintf(&b, "  newlyAffected: %s\n", joinOrNone(s.NewlyAffected))
		fmt.Fprintf(&b, "  fallbacks: %s\n", joinOrNone(s.Fallbacks))
		fmt.Fprintf(&b, "  revalidation: %s\n", joinOrNone(s.Revalidation))
		fmt.Fprintf(&b, "  unavailable: %s\n", joinOrNone(s.Unavailable))
		fmt.Fprintf(&b, "  affectedQuestions: %s\n", joinOrNone(s.AffectedQuestions))
		dutyIDs := make([]string, 0, len(s.OutstandingDuties))
		for _, d := range s.OutstandingDuties {
			dutyIDs = append(dutyIDs, fmt.Sprintf("%s(%s)", d.ID, d.Status))
		}
		fmt.Fprintf(&b, "  outstandingDuties: %s\n", joinOrNone(dutyIDs))
	case o.Development != nil:
		writeCoverageLine(&b, "development", o.Development.Coverage)
		fmt.Fprintf(&b, "entries: %d\n", len(o.Development.Entries))
		for _, de := range o.Development.Entries {
			fmt.Fprintf(&b, "  %s stage=%s reason=%s\n", de.ID, de.Stage, de.ChangeReason)
		}
	case o.Questions != nil:
		fmt.Fprintf(&b, "questions: %d\n", len(o.Questions.Questions))
		for _, q := range o.Questions.Questions {
			fmt.Fprintf(&b, "  %s status=%s topic=%s objective=%s\n", q.ID, q.Status, q.Topic, q.ObjectiveRef.ID)
		}
	default:
		writeReadingItems(&b, "items", o.Items)
	}

	if len(o.Unavailable) == 0 {
		b.WriteString("unavailable: none\n")
	} else {
		for _, c := range o.Unavailable {
			writeCoverageLine(&b, "unavailable", c)
		}
	}
	for _, n := range o.Notes {
		fmt.Fprintf(&b, "note: %s\n", n)
	}
	return b.String()
}

func writeReadingItems(b *strings.Builder, label string, items []self.ReadingItem) {
	fmt.Fprintf(b, "%s: %d\n", label, len(items))
	for _, it := range items {
		fmt.Fprintf(b, "  [%s/%s] %s %s\n", it.Facet, it.Kind, it.Key, compactRaw(it.Payload))
	}
}

func writeEvidenceTree(b *strings.Builder, t self.EvidenceTree, indent int) {
	pad := strings.Repeat("  ", indent)
	fmt.Fprintf(b, "%sclaim: %s@%s predicate=%s origin=%s finding=%s currency=%s depth=%d truncated=%t\n",
		pad, t.Root.ID, t.Root.Revision, t.Root.Predicate, t.Root.Origin, t.Root.Finding, t.Root.Currency, t.Depth, t.Truncated)
	for _, ev := range t.Supporting {
		fmt.Fprintf(b, "%s  supporting: %s/%s@%s\n", pad, ev.Owner, ev.RecordID, ev.Revision)
	}
	for _, ev := range t.Contrary {
		fmt.Fprintf(b, "%s  contrary: %s/%s@%s\n", pad, ev.Owner, ev.RecordID, ev.Revision)
	}
	for _, ch := range t.Children {
		writeEvidenceTree(b, ch, indent+1)
	}
}

func writeCoverageLine(b *strings.Builder, prefix string, c self.SourceCoverage) {
	fmt.Fprintf(b, "%s: source=%s facet=%s status=%s", prefix, c.SourceID, c.Facet, c.Status)
	if c.Diagnostic != "" {
		fmt.Fprintf(b, " diagnostic=%s", c.Diagnostic)
	}
	if c.Reason != "" {
		fmt.Fprintf(b, " reason=%s", c.Reason)
	}
	b.WriteByte('\n')
}

func compactRaw(raw json.RawMessage) string {
	var buf bytes.Buffer
	if err := json.Compact(&buf, raw); err != nil {
		return strings.TrimSpace(string(raw))
	}
	return buf.String()
}

func joinOrNone(xs []string) string {
	if len(xs) == 0 {
		return "none"
	}
	return strings.Join(xs, ", ")
}
