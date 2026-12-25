package tatrix

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"

	"github.com/WillBeebe/ada/tatrix/internal/gate"
)

var (
	ErrUnauthorized         = errors.New("tatrix: standing authorization denied")
	ErrQuarantinedTreatment = errors.New("tatrix: treatment is quarantined and cannot be reopened by rename")
	ErrCombinedTestRequired = errors.New("tatrix: conflicting sibling wins require a combined verification test")
	ErrInvalidRevision      = errors.New("tatrix: invalid graph revision")
	ErrDelegationRejected   = errors.New("tatrix: coding-agent delegation failed verification gate")
	ErrRollbackFailed       = errors.New("tatrix: selective rollback failed")
	ErrCampaignPaused       = errors.New("tatrix: campaign is paused")
)

const (
	EdgeRequiresWin   = "requires_win"
	EdgeInterfaceOnly = "interface_only"

	OriginUser   = "user"
	OriginTatrix = "tatrix"

	TargetOffline    = "offline"
	TargetCanary     = "canary"
	TargetProduction = "production"
	TargetRollback   = "rollback"
)

// SafetyLimit declares a guard threshold for a node or campaign.
type SafetyLimit struct {
	Metric           string  `json:"metric"`
	MaxErrorRate     float64 `json:"max_error_rate,omitempty"`
	MaxTailLatencyMS float64 `json:"max_tail_latency_ms,omitempty"`
	MaxRegressPct    float64 `json:"max_regress_pct,omitempty"`
}

// StandingAuthorization grants bounded pre-authorized autonomous execution
// for both user-initiated runs and tatrix-evolved children/follow-ups.
type StandingAuthorization struct {
	Origin                       string            `json:"origin,omitempty"`
	Creator                      string            `json:"creator,omitempty"`
	PolicyRev                    uint32            `json:"policy_rev,omitempty"`
	AllowOffline                 bool              `json:"allow_offline"`
	AllowCanary                  bool              `json:"allow_canary"`
	AllowProduction              bool              `json:"allow_production"`
	AllowRollback                bool              `json:"allow_rollback"`
	SharedSpendCeilingMillicents uint64            `json:"shared_spend_ceiling_millicents"`
	SharedConcurrencyCeiling     uint32            `json:"shared_concurrency_ceiling"`
	DataPermitted                bool              `json:"data_permitted"`
	RollbackRequired             bool              `json:"rollback_required"`
	MaxOpenNodes                 int               `json:"max_open_nodes,omitempty"`
	MaxDepth                     uint32            `json:"max_depth,omitempty"`
	MaxTotalBudgetSlots          int64             `json:"max_total_budget_slots,omitempty"`
	AllowParallelTrials          bool              `json:"allow_parallel_trials,omitempty"`
	QuarantinedTreatments        map[string]string `json:"quarantined_treatments,omitempty"`
	QuarantinedFingerprints      map[string]string `json:"quarantined_fingerprints,omitempty"`
}

// DefaultStandingAuthorization returns a safe default policy seeded with A3/E4 quarantine.
func DefaultStandingAuthorization(creator string) StandingAuthorization {
	if strings.TrimSpace(creator) == "" {
		creator = OriginUser
	}
	return StandingAuthorization{
		Origin:                       OriginUser,
		Creator:                      creator,
		PolicyRev:                    1,
		AllowOffline:                 true,
		AllowCanary:                  true,
		AllowProduction:              false,
		AllowRollback:                true,
		SharedSpendCeilingMillicents: 5_000_000, // $50.00 default shared cap
		SharedConcurrencyCeiling:     4,
		DataPermitted:                true,
		RollbackRequired:             true,
		MaxOpenNodes:                 64,
		MaxDepth:                     8,
		MaxTotalBudgetSlots:          1024,
		QuarantinedTreatments:        defaultQuarantineRegistry(),
		QuarantinedFingerprints:      map[string]string{},
	}
}

func defaultQuarantineRegistry() map[string]string {
	return map[string]string{
		"a3":                      "A3",
		"e4":                      "E4",
		"fixed560ms":              "A3",
		"fixed560msendpoint":      "A3",
		"thresholdretest":         "A3",
		"thresholdretestdeferred": "A3",
		"learningoff":             "E4",
		"disablelearning":         "E4",
		"nolearning":              "E4",
		"perturnlearningoff":      "E4",
	}
}

func cloneStandingAuth(p *StandingAuthorization) StandingAuthorization {
	if p == nil {
		return DefaultStandingAuthorization(OriginUser)
	}
	out := *p
	if out.Origin == "" {
		out.Origin = OriginUser
	}
	if out.Creator == "" {
		out.Creator = OriginUser
	}
	if out.PolicyRev == 0 {
		out.PolicyRev = 1
	}
	if out.MaxOpenNodes <= 0 {
		out.MaxOpenNodes = 64
	}
	if out.MaxDepth == 0 {
		out.MaxDepth = 8
	}
	if out.MaxTotalBudgetSlots <= 0 {
		out.MaxTotalBudgetSlots = 1024
	}
	if out.SharedConcurrencyCeiling == 0 {
		out.SharedConcurrencyCeiling = 1
	}
	if out.SharedSpendCeilingMillicents == 0 {
		out.SharedSpendCeilingMillicents = 5_000_000
	}
	out.QuarantinedTreatments = defaultQuarantineRegistry()
	for k, v := range p.QuarantinedTreatments {
		out.QuarantinedTreatments[normalizeToken(k)] = v
	}
	out.QuarantinedFingerprints = map[string]string{}
	for k, v := range p.QuarantinedFingerprints {
		out.QuarantinedFingerprints[k] = v
	}
	return out
}

// QuarantineTreatment records a retired treatment ID and its canonical tokens/fingerprint
// so it cannot be reopened under a renamed ID or alias.
func (p *StandingAuthorization) QuarantineTreatment(n Node, retiredID string) {
	if p.QuarantinedTreatments == nil {
		p.QuarantinedTreatments = defaultQuarantineRegistry()
	}
	if p.QuarantinedFingerprints == nil {
		p.QuarantinedFingerprints = map[string]string{}
	}
	canonID, canonKey, fp := CanonicalizeTreatment(n)
	if retiredID == "" {
		retiredID = n.ID
	}
	for _, tok := range []string{canonID, normalizeToken(n.ID), normalizeToken(n.TreatmentKey), canonKey} {
		if tok != "" {
			p.QuarantinedTreatments[tok] = retiredID
		}
	}
	if fp != "" {
		p.QuarantinedFingerprints[fp] = retiredID
	}
}

func normalizeToken(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range strings.ToLower(strings.TrimSpace(s)) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func clampUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	for maxBytes > 0 && (s[maxBytes]&0xc0) == 0x80 {
		maxBytes--
	}
	return s[:maxBytes]
}

// CanonicalizeTreatment builds deterministic lowercase identifiers and feature fingerprint.
func CanonicalizeTreatment(n Node) (canonID, canonKey, fingerprint string) {
	if n.CanonicalTreatmentID != "" {
		canonID = normalizeToken(n.CanonicalTreatmentID)
	} else {
		canonID = normalizeToken(n.ID)
	}
	rawKey := n.TreatmentKey
	if rawKey == "" {
		rawKey = n.Title
	}
	if rawKey == "" {
		rawKey = n.Hypothesis
	}
	canonKey = normalizeToken(rawKey)
	feats := append([]string(nil), n.Features...)
	for i := range feats {
		feats[i] = normalizeToken(feats[i])
	}
	slices.Sort(feats)
	h := sha256.New()
	h.Write([]byte(normalizeToken(n.Comparator)))
	h.Write([]byte{'\x00'})
	h.Write([]byte(normalizeToken(n.PrimaryMetric)))
	h.Write([]byte{'\x00'})
	h.Write([]byte(strings.Join(feats, ",")))
	if len(feats) == 0 {
		h.Write([]byte{'\x00'})
		h.Write([]byte(canonKey))
	}
	fingerprint = hex.EncodeToString(h.Sum(nil))
	return canonID, canonKey, fingerprint
}

func splitAlphaNumTokens(s string) []string {
	var tokens []string
	var cur strings.Builder
	for _, r := range strings.ToLower(s) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			cur.WriteRune(r)
		} else if cur.Len() > 0 {
			tokens = append(tokens, cur.String())
			cur.Reset()
		}
	}
	if cur.Len() > 0 {
		tokens = append(tokens, cur.String())
	}
	return tokens
}

// CheckQuarantine enforces quarantine and no-reopen-by-rename via Go canonicalization + compiled Fari 5 gate.
func CheckQuarantine(pol *StandingAuthorization, n Node) error {
	canonID, canonKey, fp := CanonicalizeTreatment(n)
	rawKeyLower := strings.ToLower(strings.TrimSpace(n.TreatmentKey + " " + n.Title + " " + n.Hypothesis + " " + strings.Join(n.Features, " ")))
	retiredParent := strings.ToLower(strings.TrimSpace(n.RetiredParentID))

	localMatch := false
	var matchID string
	if pol != nil {
		for _, cand := range []string{canonID, normalizeToken(n.ID), normalizeToken(n.TreatmentKey), canonKey, normalizeToken(n.RetiredParentID)} {
			if cand != "" {
				if id, ok := pol.QuarantinedTreatments[cand]; ok {
					localMatch = true
					matchID = id
					break
				}
			}
		}
		if !localMatch {
			for _, field := range []string{n.ID, n.CanonicalTreatmentID, n.RetiredParentID, n.TreatmentKey, n.Title, n.Hypothesis} {
				for _, tok := range splitAlphaNumTokens(field) {
					if id, ok := pol.QuarantinedTreatments[tok]; ok {
						localMatch = true
						matchID = id
						break
					}
				}
				if localMatch {
					break
				}
			}
		}
		if !localMatch && fp != "" && (len(n.Features) > 0 || n.TreatmentKey != "" || n.Hypothesis != "") {
			if id, ok := pol.QuarantinedFingerprints[fp]; ok {
				localMatch = true
				matchID = id
			}
		}
		if !localMatch {
			for k, id := range pol.QuarantinedTreatments {
				if len(k) >= 4 && strings.Contains(canonKey, k) {
					localMatch = true
					matchID = id
					break
				}
			}
		}
	}

	quarantined, err := gate.TryIsQuarantinedTreatment(
		clampUTF8(canonID, 64),
		clampUTF8(rawKeyLower, 128),
		clampUTF8(retiredParent, 64),
		localMatch,
	)
	if err != nil {
		return fmt.Errorf("%w: policy evaluation failed: %v", ErrQuarantinedTreatment, err)
	}
	if quarantined {
		if matchID != "" {
			return fmt.Errorf("%w: node %q matches retired treatment %q", ErrQuarantinedTreatment, n.ID, matchID)
		}
		return fmt.Errorf("%w: node %q matches quarantined treatment", ErrQuarantinedTreatment, n.ID)
	}
	return nil
}

// ResolveEffectiveTarget resolves the single authoritative target for both
// standing authorization and request dispatch.
func ResolveEffectiveTarget(nodeTarget, optTarget string) string {
	return firstNonEmpty(nodeTarget, optTarget, TargetOffline)
}

// AuthorizeNodeLaunch evaluates standing authorization using compiled Fari 5 gate.
func AuthorizeNodeLaunch(
	pol StandingAuthorization,
	n Node,
	defaultOrigin string,
	usedMillicents uint64,
	activeConcurrency uint32,
	legacyMinimal bool,
) (gate.AuthDecision, error) {
	return AuthorizeNodeLaunchForTarget(pol, n, defaultOrigin, ResolveEffectiveTarget(n.Target, ""), usedMillicents, activeConcurrency, legacyMinimal)
}

// AuthorizeNodeLaunchForTarget evaluates standing authorization using compiled Fari 5 gate
// against the exact resolved effectiveTarget that will be dispatched.
func AuthorizeNodeLaunchForTarget(
	pol StandingAuthorization,
	n Node,
	defaultOrigin string,
	effectiveTarget string,
	usedMillicents uint64,
	activeConcurrency uint32,
	legacyMinimal bool,
) (gate.AuthDecision, error) {
	origin := n.Origin
	if origin == "" {
		origin = defaultOrigin
	}
	if origin == "" {
		origin = pol.Origin
	}
	if origin == "" {
		origin = OriginUser
	}
	target := ResolveEffectiveTarget(effectiveTarget, n.Target)
	hasRollback := n.RollbackPath != "" || n.Fallback != "" || legacyMinimal
	qErr := CheckQuarantine(&pol, n)
	spendCeil := pol.SharedSpendCeilingMillicents
	concCeil := pol.SharedConcurrencyCeiling
	inp := gate.StandingAuthInput{
		Origin:                       clampUTF8(origin, 32),
		Creator:                      clampUTF8(pol.Creator, 64),
		PolicyRev:                    pol.PolicyRev,
		Inherited:                    n.Inherited || origin == OriginTatrix,
		Target:                       clampUTF8(target, 32),
		AllowOffline:                 pol.AllowOffline,
		AllowCanary:                  pol.AllowCanary,
		AllowProduction:              pol.AllowProduction,
		AllowRollback:                pol.AllowRollback,
		SpendUsedMillicents:          usedMillicents,
		SpendDeltaMillicents:         n.ExpectedCostMillicents,
		SpendCeilingMillicents:       spendCeil,
		ParentSpendCeilingMillicents: spendCeil,
		ActiveConcurrency:            activeConcurrency,
		RequestedSlots:               1,
		ConcurrencyCeiling:           concCeil,
		ParentConcurrencyCeiling:     concCeil,
		DataPermitted:                pol.DataPermitted,
		HasRollback:                  hasRollback,
		Quarantined:                  qErr != nil,
	}
	dec, err := gate.TryAuthorizeStanding(inp)
	if err != nil {
		return dec, fmt.Errorf("%w: %v", ErrUnauthorized, err)
	}
	if !dec.Allowed {
		if dec.Code == 3 && qErr != nil {
			return dec, qErr
		}
		return dec, fmt.Errorf("%w (%s): node %q rejected: %s", ErrUnauthorized, dec.Reason, n.ID, dec.Reason)
	}
	return dec, nil
}
