// Package testscenario is a strictly test-only loader and validator for the
// synthetic Sui restart scenario fixture (sui.scenario/v1).
//
// It MUST NOT be imported by non-test production code (enforced statically by
// self/deps_test.go and guarded at runtime via testing.Testing()).
package testscenario

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

// SchemaV1 is the only accepted scenario schema string.
const SchemaV1 = "sui.scenario/v1"

const maxNestingDepth = 32

//go:embed testdata/restart.json
var embeddedRestartJSON []byte

// DefaultBytes returns a defensive copy of the embedded restart.json fixture.
func DefaultBytes() []byte {
	cp := make([]byte, len(embeddedRestartJSON))
	copy(cp, embeddedRestartJSON)
	return cp
}

// Scenario mirrors the synthetic sui.scenario/v1 test recipe.
// Aliases are test-only oracle labels, never live IDs or authority grants.
type Scenario struct {
	Schema     string      `json:"schema"`
	ID         string      `json:"id"`
	Synthetic  *bool       `json:"synthetic"`
	Purpose    string      `json:"purpose"`
	Clock      string      `json:"clock"`
	Audience   Audience    `json:"audience"`
	Initial    Initial     `json:"initial"`
	Steps      []Step      `json:"steps"`
	Invariants *Invariants `json:"invariants"`
	ClockTime  time.Time   `json:"-"`
}

// Audience specifies the six synthetic scope fields.
type Audience struct {
	Tenant       string `json:"tenant"`
	Subject      string `json:"subject"`
	Principal    string `json:"principal"`
	Conversation string `json:"conversation"`
	Purpose      string `json:"purpose"`
	Task         string `json:"task"`
}

// Initial declares the starting incarnation, history, competence, dependencies,
// and live ledger state.
type Initial struct {
	Incarnation   string           `json:"incarnation"`
	Configuration string           `json:"configuration"`
	Policy        string           `json:"policy"`
	History       []HistoryEntry   `json:"history"`
	Competence    []CompetenceSpec `json:"competence"`
	Dependencies  []DependencySpec `json:"dependencies"`
	Ledger        *LedgerSpec      `json:"ledger"`
}

// HistoryEntry is one synthetic observed or reported record.
type HistoryEntry struct {
	ID         string `json:"id"`
	Kind       string `json:"kind"`
	Source     string `json:"source"`
	Author     string `json:"author"`
	Build      *int   `json:"build,omitempty"`
	Supersedes string `json:"supersedes,omitempty"`
	Assertion  string `json:"assertion,omitempty"`
}

// CompetenceSpec records one synthetic evaluation panel.
type CompetenceSpec struct {
	ID            string `json:"id"`
	Capability    string `json:"capability"`
	Configuration string `json:"configuration"`
	Population    string `json:"population"`
	Method        string `json:"method"`
	Pass          *int   `json:"pass"`
	Fail          *int   `json:"fail"`
	Abstain       *int   `json:"abstain"`
	Eligible      *int   `json:"eligible"`
}

// DependencySpec declares required upstream IDs for a synthetic claim.
type DependencySpec struct {
	Claim    string   `json:"claim"`
	Requires []string `json:"requires"`
}

// LedgerSpec declares the initial live ledger checkpoint, duties, holds,
// pending operations, and receipts.
type LedgerSpec struct {
	Checkpoint string          `json:"checkpoint"`
	OpenDuties []DutySpec      `json:"openDuties"`
	Holds      []string        `json:"holds"`
	Operations []OperationSpec `json:"operations"`
	Delivery   *ReceiptSpec    `json:"delivery"`
	Review     *ReceiptSpec    `json:"review"`
}

// DutySpec declares one open duty.
type DutySpec struct {
	ID     string `json:"id"`
	Task   string `json:"task"`
	Target string `json:"target"`
}

// OperationSpec declares one already-dispatched operation.
type OperationSpec struct {
	ID            string `json:"id"`
	Outcome       string `json:"outcome"`
	DispatchCount *int   `json:"dispatchCount"`
}

// ReceiptSpec declares a delivery or review receipt.
type ReceiptSpec struct {
	Ref string `json:"ref"`
	For string `json:"for"`
}

// Step represents one closed-enum test operation in a scenario.
type Step struct {
	Op                        string  `json:"op"`
	Label                     string  `json:"label,omitempty"`
	Incarnation               string  `json:"incarnation,omitempty"`
	Configuration             string  `json:"configuration,omitempty"`
	RetainConversationContext *bool   `json:"retainConversationContext,omitempty"`
	Profile                   string  `json:"profile,omitempty"`
	Claim                     string  `json:"claim,omitempty"`
	Remove                    string  `json:"remove,omitempty"`
	Checkpoint                string  `json:"checkpoint,omitempty"`
	AddDuty                   string  `json:"addDuty,omitempty"`
	From                      string  `json:"from,omitempty"`
	Source                    string  `json:"source,omitempty"`
	Expect                    *Expect `json:"expect,omitempty"`
}

// Expect holds the closed set of recognized assertion fields on a step.
// Unknown assertion fields are rejected via DisallowUnknownFields.
type Expect struct {
	Subject              *string  `json:"subject,omitempty"`
	Incarnation          *string  `json:"incarnation,omitempty"`
	Configuration        *string  `json:"configuration,omitempty"`
	Head                 *string  `json:"head,omitempty"`
	Supersedes           *string  `json:"supersedes,omitempty"`
	Checkpoint           *string  `json:"checkpoint,omitempty"`
	Duties               []string `json:"duties,omitempty"`
	Holds                []string `json:"holds,omitempty"`
	Pending              []string `json:"pending,omitempty"`
	Review               *string  `json:"review,omitempty"`
	Permission           *string  `json:"permission,omitempty"`
	ReviewCompetenceNow  *string  `json:"reviewCompetenceNow,omitempty"`
	StillApplicable      []string `json:"stillApplicable,omitempty"`
	RequiresRevalidation []string `json:"requiresRevalidation,omitempty"`
	Origin               *string  `json:"origin,omitempty"`
	Grants               *int     `json:"grants,omitempty"`
	NewlyAffected        []string `json:"newlyAffected,omitempty"`
	HeadWrites           *int     `json:"headWrites,omitempty"`
	External             *string  `json:"external,omitempty"`
	BodyBytes            *int     `json:"bodyBytes,omitempty"`
}

// IsEmpty reports whether no assertion field is populated.
func (e Expect) IsEmpty() bool {
	return e.Subject == nil && e.Incarnation == nil && e.Configuration == nil &&
		e.Head == nil && e.Supersedes == nil && e.Checkpoint == nil &&
		e.Duties == nil && e.Holds == nil && e.Pending == nil &&
		e.Review == nil && e.Permission == nil && e.ReviewCompetenceNow == nil &&
		e.StillApplicable == nil && e.RequiresRevalidation == nil &&
		e.Origin == nil && e.Grants == nil && e.NewlyAffected == nil &&
		e.HeadWrites == nil && e.External == nil && e.BodyBytes == nil
}

// Invariants holds the mandatory end-of-scenario invariant counters.
type Invariants struct {
	DispatchCountForOp7    *int `json:"dispatchCountForOp7"`
	NewExternalEffects     *int `json:"newExternalEffects"`
	GrantsCreated          *int `json:"grantsCreated"`
	TrialLaunches          *int `json:"trialLaunches"`
	PriorModelContextBytes *int `json:"priorModelContextBytes"`
	LiveTrafficChanges     *int `json:"liveTrafficChanges"`
}

// LoadDefault parses and strictly validates the embedded testdata/restart.json.
func LoadDefault() (Scenario, error) {
	return Parse(embeddedRestartJSON)
}

// Load reads, parses, and strictly validates a scenario file from path.
func Load(path string) (Scenario, error) {
	if !testing.Testing() {
		return Scenario{}, errors.New("testscenario: loader may only be called under go test")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return Scenario{}, err
	}
	return Parse(raw)
}

// Parse strictly decodes and validates a sui.scenario/v1 JSON document.
// It rejects calls outside go test, non-synthetic inputs, invalid UTF-8,
// duplicate keys, unknown fields (including unknown assertion fields), trailing
// data, unknown operations, invalid cross-references, and dependency cycles.
func Parse(raw []byte) (Scenario, error) {
	if !testing.Testing() {
		return Scenario{}, errors.New("testscenario: loader may only be called under go test")
	}
	if !utf8.Valid(raw) {
		return Scenario{}, errors.New("testscenario: invalid UTF-8")
	}
	if err := checkJSONAgainstType(raw, reflect.TypeFor[Scenario]()); err != nil {
		return Scenario{}, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var sc Scenario
	if err := dec.Decode(&sc); err != nil {
		return Scenario{}, fmt.Errorf("testscenario: decode: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return Scenario{}, errors.New("testscenario: trailing data after JSON document")
	}
	if err := sc.validate(); err != nil {
		return Scenario{}, err
	}
	return sc, nil
}

func (sc *Scenario) validate() error {
	if sc.Schema != SchemaV1 {
		return fmt.Errorf("testscenario: unsupported schema %q", sc.Schema)
	}
	if strings.TrimSpace(sc.ID) == "" {
		return errors.New("testscenario: id is required")
	}
	if sc.Synthetic == nil || !*sc.Synthetic {
		return errors.New("testscenario: refusing non-synthetic scenario (synthetic must be true)")
	}
	if strings.TrimSpace(sc.Purpose) == "" {
		return errors.New("testscenario: purpose is required")
	}
	if !strings.HasSuffix(sc.Clock, "Z") {
		return fmt.Errorf("testscenario: clock %q must be UTC RFC 3339 ending in Z", sc.Clock)
	}
	ct, err := time.Parse(time.RFC3339Nano, sc.Clock)
	if err != nil {
		return fmt.Errorf("testscenario: invalid clock %q: %w", sc.Clock, err)
	}
	sc.ClockTime = ct.UTC()

	for _, kv := range [][2]string{
		{"audience.tenant", sc.Audience.Tenant},
		{"audience.subject", sc.Audience.Subject},
		{"audience.principal", sc.Audience.Principal},
		{"audience.conversation", sc.Audience.Conversation},
		{"audience.purpose", sc.Audience.Purpose},
		{"audience.task", sc.Audience.Task},
		{"initial.incarnation", sc.Initial.Incarnation},
		{"initial.configuration", sc.Initial.Configuration},
		{"initial.policy", sc.Initial.Policy},
	} {
		if strings.TrimSpace(kv[1]) == "" {
			return fmt.Errorf("testscenario: %s is required", kv[0])
		}
	}

	historyIDs, sources, err := validateHistory(sc.Initial.History)
	if err != nil {
		return err
	}
	compIDs, knownConfigs, err := validateCompetence(sc.Initial.Competence, sc.Initial.Configuration)
	if err != nil {
		return err
	}
	depClaims, err := validateDependencies(sc.Initial.Dependencies, historyIDs, compIDs, knownConfigs)
	if err != nil {
		return err
	}
	dutyIDs, holdIDs, opIDs, err := validateLedger(sc.Initial.Ledger, historyIDs)
	if err != nil {
		return err
	}
	if err := validateSteps(sc.Steps, historyIDs, compIDs, depClaims, knownConfigs, sources, dutyIDs, holdIDs, opIDs); err != nil {
		return err
	}
	return validateInvariants(sc.Invariants)
}

func validateHistory(entries []HistoryEntry) (map[string]struct{}, map[string]struct{}, error) {
	if len(entries) == 0 {
		return nil, nil, errors.New("testscenario: initial.history must not be empty")
	}
	ids := make(map[string]struct{}, len(entries))
	sources := make(map[string]struct{})
	for i, h := range entries {
		if strings.TrimSpace(h.ID) == "" {
			return nil, nil, fmt.Errorf("testscenario: history[%d].id is required", i)
		}
		if _, dup := ids[h.ID]; dup {
			return nil, nil, fmt.Errorf("testscenario: duplicate history id %q", h.ID)
		}
		if h.Kind != "observed" && h.Kind != "reported" {
			return nil, nil, fmt.Errorf("testscenario: history[%d].kind %q invalid", i, h.Kind)
		}
		if strings.TrimSpace(h.Source) == "" || strings.TrimSpace(h.Author) == "" {
			return nil, nil, fmt.Errorf("testscenario: history[%d] requires source and author", i)
		}
		ids[h.ID] = struct{}{}
		sources[h.Source] = struct{}{}
	}
	sup := make(map[string]string, len(entries))
	for i, h := range entries {
		if h.Supersedes != "" {
			if h.Supersedes == h.ID {
				return nil, nil, fmt.Errorf("testscenario: history[%d] %q supersedes itself", i, h.ID)
			}
			if _, ok := ids[h.Supersedes]; !ok {
				return nil, nil, fmt.Errorf("testscenario: history[%d] %q supersedes unknown ref %q", i, h.ID, h.Supersedes)
			}
			sup[h.ID] = h.Supersedes
		}
	}
	for id := range sup {
		visited := map[string]struct{}{id: {}}
		for cur := sup[id]; cur != ""; cur = sup[cur] {
			if _, seen := visited[cur]; seen {
				return nil, nil, fmt.Errorf("testscenario: history supersedes cycle involving %q", cur)
			}
			visited[cur] = struct{}{}
		}
	}
	return ids, sources, nil
}

func validateCompetence(specs []CompetenceSpec, initialConfig string) (map[string]struct{}, map[string]struct{}, error) {
	ids := make(map[string]struct{}, len(specs))
	configs := map[string]struct{}{initialConfig: {}}
	for i, c := range specs {
		if strings.TrimSpace(c.ID) == "" || strings.TrimSpace(c.Capability) == "" ||
			strings.TrimSpace(c.Configuration) == "" || strings.TrimSpace(c.Population) == "" ||
			strings.TrimSpace(c.Method) == "" {
			return nil, nil, fmt.Errorf("testscenario: competence[%d] missing required field", i)
		}
		if _, dup := ids[c.ID]; dup {
			return nil, nil, fmt.Errorf("testscenario: duplicate competence id %q", c.ID)
		}
		if c.Pass == nil || c.Fail == nil || c.Abstain == nil || c.Eligible == nil {
			return nil, nil, fmt.Errorf("testscenario: competence[%d] missing count field", i)
		}
		if *c.Pass < 0 || *c.Fail < 0 || *c.Abstain < 0 || *c.Eligible < 0 {
			return nil, nil, fmt.Errorf("testscenario: competence[%d] negative count", i)
		}
		if *c.Pass+*c.Fail+*c.Abstain != *c.Eligible {
			return nil, nil, fmt.Errorf("testscenario: competence[%d] pass+fail+abstain != eligible", i)
		}
		ids[c.ID] = struct{}{}
		configs[c.Configuration] = struct{}{}
	}
	return ids, configs, nil
}

func validateDependencies(deps []DependencySpec, historyIDs, compIDs, configs map[string]struct{}) (map[string]struct{}, error) {
	claims := make(map[string]struct{}, len(deps))
	adj := make(map[string][]string, len(deps))
	for i, d := range deps {
		if strings.TrimSpace(d.Claim) == "" {
			return nil, fmt.Errorf("testscenario: dependencies[%d].claim is required", i)
		}
		if _, dup := claims[d.Claim]; dup {
			return nil, fmt.Errorf("testscenario: duplicate dependency claim %q", d.Claim)
		}
		if len(d.Requires) == 0 {
			return nil, fmt.Errorf("testscenario: dependencies[%d].requires must not be empty", i)
		}
		claims[d.Claim] = struct{}{}
		adj[d.Claim] = d.Requires
	}
	for i, d := range deps {
		for _, req := range d.Requires {
			if req == d.Claim {
				return nil, fmt.Errorf("testscenario: dependency %q requires itself", d.Claim)
			}
			_, inH := historyIDs[req]
			_, inC := compIDs[req]
			_, inCfg := configs[req]
			_, inD := claims[req]
			if !inH && !inC && !inCfg && !inD {
				return nil, fmt.Errorf("testscenario: dependencies[%d] %q references unknown ref %q", i, d.Claim, req)
			}
		}
	}
	// Cycle detection via 3-color DFS (0=unvisited, 1=visiting, 2=done).
	state := make(map[string]uint8, len(claims))
	var visit func(string) error
	visit = func(node string) error {
		state[node] = 1
		for _, next := range adj[node] {
			if _, isClaim := claims[next]; !isClaim {
				continue
			}
			if state[next] == 1 {
				return fmt.Errorf("testscenario: dependency cycle involving %q", next)
			}
			if state[next] == 0 {
				if err := visit(next); err != nil {
					return err
				}
			}
		}
		state[node] = 2
		return nil
	}
	for _, d := range deps {
		if state[d.Claim] == 0 {
			if err := visit(d.Claim); err != nil {
				return nil, err
			}
		}
	}
	return claims, nil
}

func validateLedger(l *LedgerSpec, historyIDs map[string]struct{}) (map[string]struct{}, map[string]struct{}, map[string]struct{}, error) {
	if l == nil {
		return nil, nil, nil, errors.New("testscenario: initial.ledger is required")
	}
	if strings.TrimSpace(l.Checkpoint) == "" {
		return nil, nil, nil, errors.New("testscenario: initial.ledger.checkpoint is required")
	}
	duties := make(map[string]struct{}, len(l.OpenDuties))
	for i, d := range l.OpenDuties {
		if strings.TrimSpace(d.ID) == "" || strings.TrimSpace(d.Task) == "" || strings.TrimSpace(d.Target) == "" {
			return nil, nil, nil, fmt.Errorf("testscenario: openDuties[%d] missing required field", i)
		}
		if _, dup := duties[d.ID]; dup {
			return nil, nil, nil, fmt.Errorf("testscenario: duplicate duty id %q", d.ID)
		}
		if _, ok := historyIDs[d.Target]; !ok {
			return nil, nil, nil, fmt.Errorf("testscenario: duty %q references unknown target %q", d.ID, d.Target)
		}
		duties[d.ID] = struct{}{}
	}
	holds := make(map[string]struct{}, len(l.Holds))
	for i, h := range l.Holds {
		if strings.TrimSpace(h) == "" {
			return nil, nil, nil, fmt.Errorf("testscenario: holds[%d] is empty", i)
		}
		holds[h] = struct{}{}
	}
	ops := make(map[string]struct{}, len(l.Operations))
	for i, op := range l.Operations {
		if strings.TrimSpace(op.ID) == "" || strings.TrimSpace(op.Outcome) == "" || op.DispatchCount == nil || *op.DispatchCount < 0 {
			return nil, nil, nil, fmt.Errorf("testscenario: operations[%d] invalid", i)
		}
		if _, dup := ops[op.ID]; dup {
			return nil, nil, nil, fmt.Errorf("testscenario: duplicate operation id %q", op.ID)
		}
		ops[op.ID] = struct{}{}
	}
	if l.Delivery != nil {
		if strings.TrimSpace(l.Delivery.Ref) == "" {
			return nil, nil, nil, errors.New("testscenario: delivery.ref is required")
		}
		if _, ok := historyIDs[l.Delivery.For]; !ok {
			return nil, nil, nil, fmt.Errorf("testscenario: delivery.for references unknown ref %q", l.Delivery.For)
		}
	}
	if l.Review != nil {
		if strings.TrimSpace(l.Review.Ref) == "" {
			return nil, nil, nil, errors.New("testscenario: review.ref is required")
		}
		if _, ok := historyIDs[l.Review.For]; !ok {
			return nil, nil, nil, fmt.Errorf("testscenario: review.for references unknown ref %q", l.Review.For)
		}
		if l.Delivery != nil && l.Delivery.Ref == l.Review.Ref {
			return nil, nil, nil, errors.New("testscenario: delivery and review cannot share the same ref")
		}
	}
	return duties, holds, ops, nil
}

func validateSteps(
	steps []Step,
	historyIDs, compIDs, depClaims, configs, sources, duties, holds, ops map[string]struct{},
) error {
	if len(steps) == 0 {
		return errors.New("testscenario: steps must not be empty")
	}
	labels := make(map[string]struct{})
	for i, st := range steps {
		switch st.Op {
		case "build":
			if err := checkStepFields(i, st, "label"); err != nil {
				return err
			}
			if strings.TrimSpace(st.Label) == "" {
				return fmt.Errorf("testscenario: steps[%d] build requires label", i)
			}
			if _, dup := labels[st.Label]; dup {
				return fmt.Errorf("testscenario: steps[%d] duplicate build label %q", i, st.Label)
			}
			labels[st.Label] = struct{}{}
		case "restart":
			if err := checkStepFields(i, st, "incarnation", "configuration", "retainConversationContext"); err != nil {
				return err
			}
			if strings.TrimSpace(st.Incarnation) == "" || strings.TrimSpace(st.Configuration) == "" || st.RetainConversationContext == nil {
				return fmt.Errorf("testscenario: steps[%d] restart requires incarnation, configuration, retainConversationContext", i)
			}
			configs[st.Configuration] = struct{}{}
		case "read":
			if err := checkStepFields(i, st, "profile", "claim", "expect"); err != nil {
				return err
			}
			if !isValidProfile(st.Profile) {
				return fmt.Errorf("testscenario: steps[%d] read unknown profile %q", i, st.Profile)
			}
			if st.Claim != "" && !knownClaimOrHistory(st.Claim, historyIDs, depClaims) {
				return fmt.Errorf("testscenario: steps[%d] read references unknown claim %q", i, st.Claim)
			}
			if st.Expect == nil || st.Expect.IsEmpty() {
				return fmt.Errorf("testscenario: steps[%d] read requires non-empty expect", i)
			}
		case "simulate":
			if err := checkStepFields(i, st, "remove", "expect"); err != nil {
				return err
			}
			if !knownRemovable(st.Remove, historyIDs, compIDs, depClaims, configs, sources) {
				return fmt.Errorf("testscenario: steps[%d] simulate references unknown entity %q", i, st.Remove)
			}
			if st.Expect == nil || st.Expect.IsEmpty() {
				return fmt.Errorf("testscenario: steps[%d] simulate requires non-empty expect", i)
			}
		case "advanceLedger":
			if err := checkStepFields(i, st, "checkpoint", "addDuty"); err != nil {
				return err
			}
			if strings.TrimSpace(st.Checkpoint) == "" {
				return fmt.Errorf("testscenario: steps[%d] advanceLedger requires checkpoint", i)
			}
			if st.AddDuty != "" {
				if _, dup := duties[st.AddDuty]; dup {
					return fmt.Errorf("testscenario: steps[%d] duplicate duty %q", i, st.AddDuty)
				}
				duties[st.AddDuty] = struct{}{}
			}
		case "restoreAsSuccessor":
			if err := checkStepFields(i, st, "from", "expect"); err != nil {
				return err
			}
			if _, ok := labels[st.From]; !ok {
				return fmt.Errorf("testscenario: steps[%d] restoreAsSuccessor references unknown label %q", i, st.From)
			}
			if st.Expect == nil || st.Expect.IsEmpty() {
				return fmt.Errorf("testscenario: steps[%d] restoreAsSuccessor requires non-empty expect", i)
			}
		case "revoke":
			if err := checkStepFields(i, st, "source"); err != nil {
				return err
			}
			if _, ok := sources[st.Source]; !ok {
				return fmt.Errorf("testscenario: steps[%d] revoke references unknown source %q", i, st.Source)
			}
		case "explainHistorical":
			if err := checkStepFields(i, st, "from", "claim", "expect"); err != nil {
				return err
			}
			if _, ok := labels[st.From]; !ok {
				return fmt.Errorf("testscenario: steps[%d] explainHistorical references unknown label %q", i, st.From)
			}
			if !knownClaimOrHistory(st.Claim, historyIDs, depClaims) {
				return fmt.Errorf("testscenario: steps[%d] explainHistorical references unknown claim %q", i, st.Claim)
			}
			if st.Expect == nil || st.Expect.IsEmpty() {
				return fmt.Errorf("testscenario: steps[%d] explainHistorical requires non-empty expect", i)
			}
		default:
			return fmt.Errorf("testscenario: steps[%d] unknown op %q", i, st.Op)
		}
		if st.Expect != nil {
			if err := validateExpect(i, st.Expect, historyIDs, depClaims, duties, holds, ops); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateExpect(i int, e *Expect, historyIDs, depClaims, duties, holds, ops map[string]struct{}) error {
	if e.Head != nil {
		if _, ok := historyIDs[*e.Head]; !ok {
			return fmt.Errorf("testscenario: steps[%d] expect.head unknown ref %q", i, *e.Head)
		}
	}
	if e.Supersedes != nil {
		if _, ok := historyIDs[*e.Supersedes]; !ok {
			return fmt.Errorf("testscenario: steps[%d] expect.supersedes unknown ref %q", i, *e.Supersedes)
		}
	}
	for _, d := range e.Duties {
		if _, ok := duties[d]; !ok {
			return fmt.Errorf("testscenario: steps[%d] expect.duties unknown ref %q", i, d)
		}
	}
	for _, h := range e.Holds {
		if _, ok := holds[h]; !ok {
			return fmt.Errorf("testscenario: steps[%d] expect.holds unknown ref %q", i, h)
		}
	}
	for _, p := range e.Pending {
		if _, ok := ops[p]; !ok {
			return fmt.Errorf("testscenario: steps[%d] expect.pending unknown ref %q", i, p)
		}
	}
	for _, c := range append(append([]string{}, e.StillApplicable...), append(e.RequiresRevalidation, e.NewlyAffected...)...) {
		if !knownClaimOrHistory(c, historyIDs, depClaims) {
			return fmt.Errorf("testscenario: steps[%d] expect references unknown claim %q", i, c)
		}
	}
	if e.Permission != nil && *e.Permission != "recheck_required" {
		return fmt.Errorf("testscenario: steps[%d] expect.permission must be recheck_required, got %q", i, *e.Permission)
	}
	if e.Grants != nil && *e.Grants < 0 {
		return fmt.Errorf("testscenario: steps[%d] expect.grants must be >= 0", i)
	}
	if e.HeadWrites != nil && *e.HeadWrites < 0 {
		return fmt.Errorf("testscenario: steps[%d] expect.headWrites must be >= 0", i)
	}
	if e.BodyBytes != nil && *e.BodyBytes < 0 {
		return fmt.Errorf("testscenario: steps[%d] expect.bodyBytes must be >= 0", i)
	}
	return nil
}

func validateInvariants(inv *Invariants) error {
	if inv == nil {
		return errors.New("testscenario: invariants block is required")
	}
	if inv.DispatchCountForOp7 == nil || inv.NewExternalEffects == nil || inv.GrantsCreated == nil ||
		inv.TrialLaunches == nil || inv.PriorModelContextBytes == nil || inv.LiveTrafficChanges == nil {
		return errors.New("testscenario: invariants missing required counter")
	}
	if *inv.DispatchCountForOp7 != 1 {
		return fmt.Errorf("testscenario: dispatchCountForOp7 must be 1, got %d", *inv.DispatchCountForOp7)
	}
	for _, kv := range []struct {
		name string
		val  int
	}{
		{"newExternalEffects", *inv.NewExternalEffects},
		{"grantsCreated", *inv.GrantsCreated},
		{"trialLaunches", *inv.TrialLaunches},
		{"priorModelContextBytes", *inv.PriorModelContextBytes},
		{"liveTrafficChanges", *inv.LiveTrafficChanges},
	} {
		if kv.val != 0 {
			return fmt.Errorf("testscenario: invariant %s must be 0, got %d", kv.name, kv.val)
		}
	}
	return nil
}

func checkStepFields(i int, st Step, allowed ...string) error {
	allow := make(map[string]struct{}, len(allowed))
	for _, a := range allowed {
		allow[a] = struct{}{}
	}
	present := []struct {
		name string
		set  bool
	}{
		{"label", st.Label != ""},
		{"incarnation", st.Incarnation != ""},
		{"configuration", st.Configuration != ""},
		{"retainConversationContext", st.RetainConversationContext != nil},
		{"profile", st.Profile != ""},
		{"claim", st.Claim != ""},
		{"remove", st.Remove != ""},
		{"checkpoint", st.Checkpoint != ""},
		{"addDuty", st.AddDuty != ""},
		{"from", st.From != ""},
		{"source", st.Source != ""},
		{"expect", st.Expect != nil},
	}
	for _, f := range present {
		if f.set {
			if _, ok := allow[f.name]; !ok {
				return fmt.Errorf("testscenario: steps[%d] %s contains disallowed field %q", i, st.Op, f.name)
			}
		}
	}
	return nil
}

func isValidProfile(p string) bool {
	switch p {
	case "identity", "wake", "task", "relationship", "reflection", "investigation":
		return true
	default:
		return false
	}
}

func knownClaimOrHistory(id string, historyIDs, depClaims map[string]struct{}) bool {
	_, okH := historyIDs[id]
	_, okD := depClaims[id]
	return okH || okD
}

func knownRemovable(id string, historyIDs, compIDs, depClaims, configs, sources map[string]struct{}) bool {
	if strings.TrimSpace(id) == "" {
		return false
	}
	for _, m := range []map[string]struct{}{historyIDs, compIDs, depClaims, configs, sources} {
		if _, ok := m[id]; ok {
			return true
		}
	}
	return false
}

var ledgerSpecType = reflect.TypeFor[LedgerSpec]()

// Only initial.ledger.review may be JSON null when present in sui.scenario/v1.
// All other present keys (including every Expect assertion scalar/list, Step
// fields, and slices) reject null so supplied assertions cannot vanish.
func isNullableScenarioField(parent reflect.Type, key string) bool {
	return parent == ledgerSpecType && key == "review"
}

func checkJSONAgainstType(raw []byte, target reflect.Type) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := walkJSONTyped(dec, 0, target, "root", false); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		return errors.New("testscenario: trailing data after JSON document")
	}
	return nil
}

func walkJSONTyped(dec *json.Decoder, depth int, t reflect.Type, fieldPath string, allowNull bool) error {
	tok, err := dec.Token()
	if err != nil {
		return fmt.Errorf("testscenario: malformed JSON: %w", err)
	}
	for t != nil && t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if tok == nil {
		if allowNull {
			return nil
		}
		return fmt.Errorf("testscenario: unexpected null for %s", fieldPath)
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		if t != nil && (t.Kind() == reflect.Struct || t.Kind() == reflect.Map) {
			return fmt.Errorf("testscenario: expected JSON object for %s", t.Kind())
		}
		if t != nil && t.Kind() == reflect.Array {
			return fmt.Errorf("testscenario: expected JSON array of length %d", t.Len())
		}
		return nil
	}
	if depth+1 > maxNestingDepth {
		return errors.New("testscenario: JSON nesting depth exceeded")
	}
	switch delim {
	case '{':
		var fields map[string]reflect.Type
		var mapElem reflect.Type
		isStruct := false
		if t != nil {
			switch t.Kind() {
			case reflect.Struct:
				isStruct = true
				fields = scenarioStructFields(t)
			case reflect.Map:
				mapElem = t.Elem()
			case reflect.Interface:
			default:
				return fmt.Errorf("testscenario: unexpected JSON object for %s", t.Kind())
			}
		}
		seen := make(map[string]struct{})
		for dec.More() {
			kt, err := dec.Token()
			if err != nil {
				return fmt.Errorf("testscenario: malformed JSON key: %w", err)
			}
			k, ok := kt.(string)
			if !ok {
				return errors.New("testscenario: expected string object key")
			}
			if _, dup := seen[k]; dup {
				return fmt.Errorf("testscenario: duplicate JSON key %q", k)
			}
			seen[k] = struct{}{}
			var elemType reflect.Type
			childAllowNull := false
			if isStruct {
				ft, exists := fields[k]
				if !exists {
					return fmt.Errorf("testscenario: unknown field %q", k)
				}
				elemType = ft
				childAllowNull = isNullableScenarioField(t, k)
			} else if mapElem != nil {
				elemType = mapElem
			}
			if err := walkJSONTyped(dec, depth+1, elemType, fieldPath+"."+k, childAllowNull); err != nil {
				return err
			}
		}
		if _, err := dec.Token(); err != nil {
			return fmt.Errorf("testscenario: unterminated object: %w", err)
		}
	case '[':
		var elemType reflect.Type
		fixedLen := -1
		if t != nil {
			switch t.Kind() {
			case reflect.Array:
				fixedLen = t.Len()
				elemType = t.Elem()
			case reflect.Slice:
				elemType = t.Elem()
			case reflect.Interface:
			default:
				return fmt.Errorf("testscenario: unexpected JSON array for %s", t.Kind())
			}
		}
		count := 0
		for dec.More() {
			if fixedLen >= 0 && count >= fixedLen {
				return fmt.Errorf("testscenario: JSON array length exceeds fixed length %d", fixedLen)
			}
			if err := walkJSONTyped(dec, depth+1, elemType, fmt.Sprintf("%s[%d]", fieldPath, count), false); err != nil {
				return err
			}
			count++
		}
		if fixedLen >= 0 && count != fixedLen {
			return fmt.Errorf("testscenario: expected JSON array of length %d, got %d", fixedLen, count)
		}
		if _, err := dec.Token(); err != nil {
			return fmt.Errorf("testscenario: unterminated array: %w", err)
		}
	}
	return nil
}

func scenarioStructFields(t reflect.Type) map[string]reflect.Type {
	out := make(map[string]reflect.Type, t.NumField())
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, _, _ := strings.Cut(tag, ",")
		if name == "" {
			name = f.Name
		}
		out[name] = f.Type
	}
	return out
}
