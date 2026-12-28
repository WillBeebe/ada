package delivery

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
)

type stubAuthPort struct {
	caps    evnectere.ReviewPortCapabilities
	capsErr error
	snap    evnectere.ReviewSnapshot
	snapErr error
	onSnap  func()
	repairs int
}

func (s *stubAuthPort) ReviewCapabilities(context.Context) (evnectere.ReviewPortCapabilities, error) {
	return s.caps, s.capsErr
}

func (s *stubAuthPort) ObserveReviews(context.Context, evnectere.ReviewScope, evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, error) {
	return evnectere.ObserveReviewsResponse{}, nil
}

func (s *stubAuthPort) SnapshotReviews(context.Context, evnectere.ReviewScope) (evnectere.ReviewSnapshot, error) {
	if s.onSnap != nil {
		s.onSnap()
	}
	return s.snap, s.snapErr
}

func (s *stubAuthPort) RepairPendingSlot(context.Context, evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
	s.repairs++
	return evnectere.RepairPendingSlotResult{}, errors.New("probe must never call RepairPendingSlot")
}

func (s *stubAuthPort) LookupRepair(context.Context, evnectere.ReviewScope, string, string) (evnectere.RepairLookupResult, error) {
	return evnectere.RepairLookupResult{}, nil
}

func TestA02EvaluateDualVetoMatrixAndBoundaries(t *testing.T) {
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)

	// Row 1: Allow x Allow.
	d1 := EvaluateDualVeto(DutyCommitted, SideAssessment{Verdict: VerdictAllow, Reason: "ok"}, SideAssessment{Verdict: VerdictAllow, Reason: "rt_ok"}, now)
	if d1.Row != VetoRowAllowAllow || d1.Outcome != VetoAllow || !d1.Allowed || d1.KeepReservation {
		t.Fatalf("row1 = %+v", d1)
	}

	// Row 2: Refuse x Allow preserves Ada reason.
	d2 := EvaluateDualVeto(DutyCommitted, SideAssessment{Verdict: VerdictRefuse, Reason: "permission_denied"}, SideAssessment{Verdict: VerdictAllow, Reason: "rt_ok"}, now)
	if d2.Row != VetoRowRefuseAllow || d2.Outcome != VetoRefuse || d2.Allowed || d2.AdaReason != "permission_denied" {
		t.Fatalf("row2 = %+v", d2)
	}

	// Row 3: Allow x Refuse preserves runtime reason.
	d3 := EvaluateDualVeto(DutyCommitted, SideAssessment{Verdict: VerdictAllow}, SideAssessment{Verdict: VerdictRefuse, Reason: "witness_dissent_active"}, now)
	if d3.Row != VetoRowAllowRefuse || d3.Outcome != VetoRefuse || d3.Allowed || d3.RuntimeReason != "witness_dissent_active" {
		t.Fatalf("row3 = %+v", d3)
	}

	// Row 4: Refuse x Refuse retains BOTH reasons.
	d4 := EvaluateDualVeto(DutyAdmission, SideAssessment{Verdict: VerdictRefuse, Reason: "budget_ceiling_exceeded"}, SideAssessment{Verdict: VerdictRefuse, Reason: "runtime_auth_denied"}, now)
	if d4.Row != VetoRowRefuseRefuse || d4.Outcome != VetoRefuse || d4.Allowed ||
		d4.AdaReason != "budget_ceiling_exceeded" || d4.RuntimeReason != "runtime_auth_denied" || len(d4.RetainedReasons) != 2 {
		t.Fatalf("row4 = %+v", d4)
	}

	// Exact expiry boundary (-1ns allow, 0 stale, +1ns stale) on both sides.
	for _, side := range []string{"ada", "runtime"} {
		before := SideAssessment{Verdict: VerdictAllow, ExpiresAt: now.Add(time.Nanosecond)}
		at := SideAssessment{Verdict: VerdictAllow, ExpiresAt: now}
		ageBefore := SideAssessment{Verdict: VerdictAllow, ObservedAt: now.Add(-10*time.Second + time.Nanosecond), MaxAge: 10 * time.Second}
		ageAt := SideAssessment{Verdict: VerdictAllow, ObservedAt: now.Add(-10 * time.Second), MaxAge: 10 * time.Second}
		allow := SideAssessment{Verdict: VerdictAllow}
		eval := func(duty DutyType, s SideAssessment) DualVetoDecision {
			if side == "ada" {
				return EvaluateDualVeto(duty, s, allow, now)
			}
			return EvaluateDualVeto(duty, allow, s, now)
		}
		if got := eval(DutyCommitted, before); got.Outcome != VetoAllow {
			t.Fatalf("%s ExpiresAt -1ns = %+v, want allow", side, got)
		}
		if got := eval(DutyCommitted, at); got.Outcome != VetoHold || !got.KeepReservation {
			t.Fatalf("%s ExpiresAt == now (committed) = %+v, want hold", side, got)
		}
		if got := eval(DutyAdmission, at); got.Outcome != VetoAbstain || got.KeepReservation {
			t.Fatalf("%s ExpiresAt == now (admission) = %+v, want abstain", side, got)
		}
		if got := eval(DutyCommitted, ageBefore); got.Outcome != VetoAllow {
			t.Fatalf("%s MaxAge -1ns = %+v, want allow", side, got)
		}
		if got := eval(DutyInFlight, ageAt); got.Outcome != VetoHold || !got.KeepReservation {
			t.Fatalf("%s MaxAge == 0 (in_flight) = %+v, want hold", side, got)
		}
	}

	// Missing evaluation instant with expiry/MaxAge fails closed to stale.
	noNow := EvaluateDualVeto(DutyAdmission, SideAssessment{Verdict: VerdictAllow, ExpiresAt: now}, SideAssessment{Verdict: VerdictAllow}, time.Time{})
	if noNow.Outcome != VetoAbstain || noNow.AdaVerdict != VerdictStale {
		t.Fatalf("missing now = %+v, want abstain/stale", noNow)
	}

	// Missing/stale paired with Allow, Refuse, Missing, Stale across admission vs committed/in-flight/unknown.
	uncertain := []SideAssessment{
		{Verdict: VerdictMissing, Reason: "miss"},
		{Verdict: VerdictStale, Reason: "old"},
		{Verdict: ""},
		{Verdict: "bogus"},
		{Verdict: VerdictAllow, MaxAge: -time.Second},
		{Verdict: VerdictAllow, MaxAge: time.Second}, // missing ObservedAt
	}
	peers := []SideAssessment{
		{Verdict: VerdictAllow, Reason: "ok"},
		{Verdict: VerdictRefuse, Reason: "no"},
	}
	for _, u := range uncertain {
		for _, p := range peers {
			for _, swap := range []bool{false, true} {
				a, b := u, p
				if swap {
					a, b = p, u
				}
				adm := EvaluateDualVeto(DutyAdmission, a, b, now)
				if adm.Outcome != VetoAbstain || adm.Allowed || adm.Row != VetoRowMissingOrStaleByAny {
					t.Fatalf("admission (%+v, %+v) = %+v, want abstain", a, b, adm)
				}
				cmt := EvaluateDualVeto(DutyCommitted, a, b, now)
				if cmt.Outcome != VetoHold || cmt.Allowed || !cmt.KeepReservation {
					t.Fatalf("committed (%+v, %+v) = %+v, want hold", a, b, cmt)
				}
				unk := EvaluateDualVeto("", a, b, now)
				if unk.Outcome != VetoHold || unk.Allowed || !unk.KeepReservation {
					t.Fatalf("unknown duty (%+v, %+v) = %+v, want hold", a, b, unk)
				}
			}
		}
	}

	// Expired refusal retains prior refusal suffix while classifying stale.
	expRef := EvaluateDualVeto(DutyCommitted, SideAssessment{Verdict: VerdictRefuse, Reason: "revoked_key", ExpiresAt: now}, SideAssessment{Verdict: VerdictAllow}, now)
	if expRef.AdaVerdict != VerdictStale || !strings.Contains(expRef.AdaReason, "revoked_key") {
		t.Fatalf("expired refuse = %+v, want stale retaining revoked_key", expRef)
	}

	// Blank or unrecognized duty types must be rejected and never return Allow even on Allow x Allow.
	for _, good := range []DutyType{DutyAdmission, DutyCommitted, DutyInFlight} {
		if !good.Valid() || ValidateDutyType(good) != nil {
			t.Fatalf("expected valid duty %q", good)
		}
	}
	for _, bad := range []DutyType{"", " ", " committed ", "unknown", "Committed"} {
		if bad.Valid() || !errors.Is(ValidateDutyType(bad), ErrInvalidDutyType) {
			t.Fatalf("expected ErrInvalidDutyType for %q, got %v", bad, ValidateDutyType(bad))
		}
		for _, pair := range [][2]SideAssessment{
			{{Verdict: VerdictAllow, Reason: "ok"}, {Verdict: VerdictAllow, Reason: "rt_ok"}},
			{{Verdict: VerdictRefuse, Reason: "\u212a Bearer bad-duty-tok"}, {Verdict: VerdictAllow, Reason: "rt_ok"}},
			{{Verdict: VerdictAllow, Reason: "ok"}, {Verdict: VerdictRefuse, Reason: "no"}},
		} {
			got := EvaluateDualVeto(bad, pair[0], pair[1], now)
			if got.Allowed || got.Outcome != VetoHold || !got.KeepReservation || len(got.RetainedReasons) == 0 || got.RetainedReasons[0] != "invalid_duty" {
				t.Fatalf("EvaluateDualVeto(%q, %+v) = %+v, want hold/invalid_duty", bad, pair, got)
			}
			if strings.Contains(got.CombinedReason, "bad-duty-tok") {
				t.Fatalf("EvaluateDualVeto(%q) leaked token in %q", bad, got.CombinedReason)
			}
		}
	}
}

func TestA02EnvelopeValidationTenantIsolationAndSanitize(t *testing.T) {
	valid := AuthorityEnvelope{
		Namespace:   "tenant-a",
		Schema:      AuthorityEnvelopeSchemaV1,
		Principal:   "ada-adapter",
		Purpose:     "followup",
		Generation:  1,
		SwarmID:     "swm-1",
		Label:       "shared-label",
		PayloadSize: 128,
		MaxSize:     1024,
	}
	if err := ValidateAuthorityEnvelope(valid); err != nil {
		t.Fatalf("valid envelope rejected: %v", err)
	}

	badCases := []struct {
		name string
		mut  func(*AuthorityEnvelope)
	}{
		{"empty_namespace", func(e *AuthorityEnvelope) { e.Namespace = "" }},
		{"padded_namespace", func(e *AuthorityEnvelope) { e.Namespace = " tenant-a " }},
		{"slash_namespace", func(e *AuthorityEnvelope) { e.Namespace = "tenant/a" }},
		{"bad_schema", func(e *AuthorityEnvelope) { e.Schema = "wrong/v0" }},
		{"empty_principal", func(e *AuthorityEnvelope) { e.Principal = "" }},
		{"ctrl_principal", func(e *AuthorityEnvelope) { e.Principal = "ada\nadapter" }},
		{"empty_purpose", func(e *AuthorityEnvelope) { e.Purpose = "" }},
		{"zero_generation", func(e *AuthorityEnvelope) { e.Generation = 0 }},
		{"gen_mismatch", func(e *AuthorityEnvelope) { e.ExpectedGeneration = 2 }},
		{"negative_size", func(e *AuthorityEnvelope) { e.PayloadSize = -1 }},
		{"oversized_payload", func(e *AuthorityEnvelope) { e.PayloadSize = 1025 }},
		{"oversized_token", func(e *AuthorityEnvelope) { e.Principal = strings.Repeat("a", MaxAuthorityTokenBytes+1) }},
		{"slash_owner_issuer", func(e *AuthorityEnvelope) { e.OwnerIssuer = "ada/eventum" }},
		{"unicode_space_token", func(e *AuthorityEnvelope) { e.Principal = "ada\u00a0adapter" }},
	}
	for _, tc := range badCases {
		e := valid
		tc.mut(&e)
		if err := ValidateAuthorityEnvelope(e); !errors.Is(err, ErrInvalidAuthorityEnvelope) {
			t.Fatalf("%s: err = %v, want ErrInvalidAuthorityEnvelope", tc.name, err)
		}
	}

	// Distinct tenants with identical label and delimiter collisions remain distinct.
	other := valid
	other.Namespace = "tenant-b"
	if valid.ScopeKey() == other.ScopeKey() {
		t.Fatalf("distinct tenants collided: %q", valid.ScopeKey())
	}
	c1 := AuthorityEnvelope{Namespace: "a|b", SwarmID: "c", Label: "x"}
	c2 := AuthorityEnvelope{Namespace: "a", SwarmID: "b|c", Label: "x"}
	if c1.ScopeKey() == c2.ScopeKey() {
		t.Fatalf("delimiter collision in ScopeKey: %q", c1.ScopeKey())
	}

	// ValidateIssuer defaults and rejects whitespace/separators.
	if got, err := ValidateIssuer("", "ada-eventum"); err != nil || got != "ada-eventum" {
		t.Fatalf("ValidateIssuer default = (%q, %v)", got, err)
	}
	for _, bad := range []string{" ", " ada", "ada ", "a/b", "a\nb"} {
		if _, err := ValidateIssuer(bad, "def"); err == nil {
			t.Fatalf("ValidateIssuer(%q) succeeded, want error", bad)
		}
	}

	// SanitizeReason strips control chars, redacts bearer tokens, and enforces byte bound.
	san := SanitizeReason("denied\nAuthorization: Bearer super-secret-tok-123, retry", "fb")
	if strings.Contains(san, "super-secret-tok-123") || strings.Contains(san, "\n") || !strings.Contains(san, "Bearer [redacted]") {
		t.Fatalf("SanitizeReason = %q", san)
	}
	long := SanitizeReason(strings.Repeat("x", MaxAuthorityReasonBytes+100), "fb")
	if len(long) > MaxAuthorityReasonBytes {
		t.Fatalf("SanitizeReason len = %d > %d", len(long), MaxAuthorityReasonBytes)
	}

	// ASCII-only case folding preserves byte offsets across Unicode runes whose
	// strings.ToLower mapping shrinks (U+212A 'K', U+017F 'ſ') or expands (U+0130 'İ'),
	// redacts quoted/escaped/multiple synthetic markers, and stays idempotent.
	sanitizeCases := []struct {
		name   string
		in     string
		want   string
		forbid []string
	}{
		{"kelvin_prefix", "\u212a Bearer sample", "\u212a Bearer [redacted]", []string{"sample"}},
		{"kelvin_adjacent", "\u212aBearer sample", "\u212aBearer [redacted]", []string{"sample"}},
		{"dotted_i_prefix", "\u0130 Bearer sample", "\u0130 Bearer [redacted]", []string{"sample"}},
		{"long_s_prefix", "\u017f bearer sample", "\u017f bearer [redacted]", []string{"sample"}},
		{"mixed_unicode_prefix", "\u212a\u212a\u0130\u0130 BEARER sample", "\u212a\u212a\u0130\u0130 BEARER [redacted]", []string{"sample"}},
		{"invalid_utf8_prefix", "\xff Bearer sample", "\ufffd Bearer [redacted]", []string{"sample"}},
		{"double_quoted", `Bearer "sample"`, `Bearer [redacted]`, []string{"sample"}},
		{"double_quoted_spaces", `Bearer "two word sample", retry`, `Bearer [redacted], retry`, []string{"two", "sample"}},
		{"double_quoted_escaped", `Bearer "esc \"inner\" tok" tail`, `Bearer [redacted] tail`, []string{"inner", "tok"}},
		{"single_quoted", `Bearer 'a, b; c' tail`, `Bearer [redacted] tail`, []string{"a, b"}},
		{"backtick_quoted", "Bearer `sample` tail", "Bearer [redacted] tail", []string{"sample"}},
		{"no_space_quote", `Bearer"sample"`, `Bearer [redacted]`, []string{"sample"}},
		{"unterminated_quote", `Bearer "unterminated sample`, `Bearer [redacted]`, []string{"unterminated", "sample"}},
		{"percent_q_wrapped", `hdr="Bearer \"sample\""`, `hdr="Bearer [redacted]"`, []string{"sample"}},
		{"percent_q_plain", `hdr="Bearer sample"`, `hdr="Bearer [redacted]"`, []string{"sample"}},
		{"eq_and_colon", `Bearer="eq-val" bearer='sq-val' BEARER: "col-val"`, `Bearer=[redacted] bearer=[redacted] BEARER: [redacted]`, []string{"eq-val", "sq-val", "col-val"}},
		{"repeated_bearer", `Bearer Bearer sample`, `Bearer [redacted]`, []string{"sample"}},
		{"auth_header_variants", `Authorization: Bearer a1; authorization: Basic b2; Authorization: "Bearer c3"; authorization=d4`, `Authorization: Bearer [redacted]; authorization: Basic [redacted]; Authorization: [redacted]; authorization=[redacted]`, []string{"a1", "b2", "c3", "d4"}},
		{"multiple_markers", "\u212a Bearer s1, \u0130 bearer \"s2\"; token=\"s3\" api_key=s4 x-api-key: 's5' secret=\"s6\" password: s7", "\u212a Bearer [redacted], \u0130 bearer [redacted]; token=[redacted] api_key=[redacted] x-api-key: [redacted] secret=[redacted] password: [redacted]", []string{"s1", "s2", "s3", "s4", "s5", "s6", "s7"}},
		{"redacted_tail_absorbed", `Bearer [redacted]sample`, `Bearer [redacted]`, []string{"sample"}},
		{"already_redacted", `Bearer [redacted]`, `Bearer [redacted]`, nil},
		{"c1_control_stripped", "ok\u0085\x1fdone", "ok done", nil},
		{"preserves_plain_words", `forebearer ok token expired revoked_key basic check`, `forebearer ok token expired revoked_key basic check`, nil},
		{"trailing_bearer_only", `Bearer`, `Bearer`, nil},
	}
	for _, tc := range sanitizeCases {
		got := SanitizeReason(tc.in, "fb")
		if !utf8.ValidString(got) {
			t.Fatalf("%s: invalid UTF-8 output %q", tc.name, got)
		}
		if got != tc.want {
			t.Fatalf("%s: SanitizeReason(%q) = %q, want %q", tc.name, tc.in, got, tc.want)
		}
		for _, bad := range tc.forbid {
			if strings.Contains(got, bad) {
				t.Fatalf("%s: output %q leaked %q", tc.name, got, bad)
			}
		}
		if again := SanitizeReason(got, "fb"); again != got {
			t.Fatalf("%s: not idempotent: first=%q second=%q", tc.name, got, again)
		}
	}

	// AuthorityError.Error also sanitizes directly constructed assessments.
	ae := NewAuthorityError(SideAssessment{Verdict: VerdictRefuse, Reason: "\u212a Bearer \"direct-sample\""})
	if strings.Contains(ae.Error(), "direct-sample") || !strings.Contains(ae.Error(), "[redacted]") {
		t.Fatalf("AuthorityError.Error() leaked or skipped redaction: %q", ae.Error())
	}

	// Both retained reasons in EvaluateDualVeto (Refuse x Refuse and expired/Missing|Stale x Any)
	// must redact Unicode-prefix, quoted, and multiple synthetic markers.
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	adaRaw := "\u212a Bearer ada-s1; BEARER=\"ada s2\", token='ada-s3'"
	rtRaw := "\u0130 bearer \"rt-s1\" Authorization: Bearer 'rt-s2' api_key=rt-s3"
	secrets := []string{"ada-s1", "ada s2", "ada-s3", "rt-s1", "rt-s2", "rt-s3"}
	for _, tc := range []struct {
		name string
		dec  DualVetoDecision
	}{
		{
			"refuse_x_refuse",
			EvaluateDualVeto(DutyCommitted, SideAssessment{Verdict: VerdictRefuse, Reason: adaRaw}, SideAssessment{Verdict: VerdictRefuse, Reason: rtRaw}, now),
		},
		{
			"stale_refuse_x_refuse",
			EvaluateDualVeto(DutyCommitted, SideAssessment{Verdict: VerdictRefuse, Reason: adaRaw, ExpiresAt: now}, SideAssessment{Verdict: VerdictRefuse, Reason: rtRaw}, now),
		},
		{
			"missing_x_refuse",
			EvaluateDualVeto(DutyAdmission, SideAssessment{Verdict: VerdictMissing, Reason: adaRaw}, SideAssessment{Verdict: VerdictRefuse, Reason: rtRaw}, now),
		},
	} {
		if len(tc.dec.RetainedReasons) != 2 {
			t.Fatalf("%s: expected 2 retained reasons, got %+v", tc.name, tc.dec.RetainedReasons)
		}
		all := append([]string{tc.dec.AdaReason, tc.dec.RuntimeReason, tc.dec.CombinedReason}, tc.dec.RetainedReasons...)
		for _, field := range all {
			for _, sec := range secrets {
				if strings.Contains(field, sec) {
					t.Fatalf("%s: leaked %q in %q", tc.name, sec, field)
				}
			}
			if !strings.Contains(field, "[redacted]") {
				t.Fatalf("%s: expected [redacted] in %q", tc.name, field)
			}
		}
	}
}

func TestA02ProbeReviewPortAuthority(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	scope := evnectere.ReviewScope{Namespace: "t1", SwarmID: "swm-1", CallerPrincipal: "ada"}

	if got := ProbeReviewPortAuthority(ctx, nil, scope, PortAuthorityOptions{Now: now}); got.Verdict != VerdictMissing {
		t.Fatalf("nil port = %+v, want missing", got)
	}

	port := &stubAuthPort{
		caps: evnectere.LiveReviewCapabilities("2.0.0", true),
		snap: evnectere.ReviewSnapshot{
			CapturedAt:      now.Add(-5 * time.Second),
			HighWaterCursor: "seq:5",
			Slots: []evnectere.ReviewSlotProjection{{
				Subject:           evnectere.ReviewSubject{SwarmID: "swm-1", TaskName: "t-1"},
				Slot:              evnectere.ReviewSlotRef{SlotID: "s-1"},
				Epoch:             2,
				Status:            evnectere.SlotPending,
				CurrentAssignment: &evnectere.ReviewAssignment{AssignmentID: "asg-2"},
			}},
		},
	}

	ok := ProbeReviewPortAuthority(ctx, port, scope, PortAuthorityOptions{
		Now: now, MaxAge: 10 * time.Second, TaskName: "t-1", SlotID: "s-1",
		ExpectedEpoch: 2, ExpectedAssignment: "asg-2", RequireRepairCap: true,
	})
	if ok.Verdict != VerdictAllow || port.repairs != 0 {
		t.Fatalf("allow probe = %+v repairs=%d", ok, port.repairs)
	}

	stale := ProbeReviewPortAuthority(ctx, port, scope, PortAuthorityOptions{
		Now: now, MaxAge: 5 * time.Second, TaskName: "t-1", SlotID: "s-1",
	})
	if stale.Verdict != VerdictStale {
		t.Fatalf("stale boundary probe = %+v, want stale", stale)
	}

	epochMismatch := ProbeReviewPortAuthority(ctx, port, scope, PortAuthorityOptions{
		Now: now, TaskName: "t-1", SlotID: "s-1", ExpectedEpoch: 1,
	})
	if epochMismatch.Verdict != VerdictRefuse || !strings.Contains(epochMismatch.Reason, "epoch_mismatch") {
		t.Fatalf("epoch mismatch = %+v, want refuse", epochMismatch)
	}

	port.snap.Slots[0].Status = evnectere.SlotBlocked
	port.snap.Slots[0].BlockedReason = "witness_dissent_active"
	blocked := ProbeReviewPortAuthority(ctx, port, scope, PortAuthorityOptions{Now: now, TaskName: "t-1", SlotID: "s-1"})
	if blocked.Verdict != VerdictRefuse || blocked.Reason != "witness_dissent_active" {
		t.Fatalf("blocked probe = %+v, want refuse with BlockedReason", blocked)
	}

	port.caps.ShadowModeOnly = true
	shadow := ProbeReviewPortAuthority(ctx, port, scope, PortAuthorityOptions{Now: now, RequireRepairCap: true})
	if shadow.Verdict != VerdictRefuse || shadow.Reason != "runtime_shadow_mode_only" {
		t.Fatalf("shadow probe = %+v, want refuse", shadow)
	}
	port.caps.ShadowModeOnly = false

	port.snapErr = contract.NewError(contract.ErrKindDenied, contract.ReasonUnauthorized, "forbidden")
	denied := ProbeReviewPortAuthority(ctx, port, scope, PortAuthorityOptions{Now: now})
	if denied.Verdict != VerdictRefuse || !strings.Contains(denied.Reason, "runtime_auth_denied") {
		t.Fatalf("denied probe = %+v, want refuse", denied)
	}

	port.snapErr = contract.NewError(contract.ErrKindTransient, contract.ReasonDispatchUnknown, "503 unavailable")
	unavail := ProbeReviewPortAuthority(ctx, port, scope, PortAuthorityOptions{Now: now})
	if unavail.Verdict != VerdictMissing {
		t.Fatalf("transient probe = %+v, want missing", unavail)
	}

	if port.repairs != 0 {
		t.Fatalf("probe invoked RepairPendingSlot %d times, want 0", port.repairs)
	}
}

type countingAuthority struct {
	calls int
	side  SideAssessment
}

func (c *countingAuthority) CheckAuthority(context.Context, AuthorityRequest) SideAssessment {
	c.calls++
	return c.side
}

type nestedMetaAuthority struct {
	Metadata any
	side     SideAssessment
	calls    *int
}

func (c nestedMetaAuthority) CheckAuthority(context.Context, AuthorityRequest) SideAssessment {
	if c.calls != nil {
		*c.calls++
	}
	return c.side
}

var zeroSizedAuthCalls int

type zeroSizedAuthority struct{}

func (*zeroSizedAuthority) CheckAuthority(context.Context, AuthorityRequest) SideAssessment {
	zeroSizedAuthCalls++
	return SideAssessment{Verdict: VerdictAllow, Reason: "zero_ok"}
}

func TestA02TargetBindingAndAuthorityIntersection(t *testing.T) {
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	base := evnectere.RepairPendingSlotRequest{
		EffectKey:   "op-1",
		Scope:       evnectere.ReviewScope{Namespace: "ns-a", SwarmID: "sw-1", CallerPrincipal: "p-1"},
		RequestedBy: "p-1",
		RequestedAt: now,
	}
	same := base
	same.RequestedAt = now.Add(time.Minute)
	if !SameRepairTarget(base, "dig-1", same, "dig-1") {
		t.Fatal("SameRepairTarget rejected identical request differing only in RequestedAt")
	}
	if SameRepairTarget(base, "", same, "") {
		t.Fatal("SameRepairTarget accepted empty digests")
	}
	if SameRepairTarget(base, "dig-1", same, "dig-2") {
		t.Fatal("SameRepairTarget accepted differing digests")
	}
	diffNS := same
	diffNS.Scope.Namespace = "ns-b"
	if SameRepairTarget(base, "dig-1", diffNS, "dig-1") {
		t.Fatal("SameRepairTarget accepted differing namespace")
	}
	diffKey := same
	diffKey.EffectKey = "op-2"
	if SameRepairTarget(base, "dig-1", diffKey, "dig-1") {
		t.Fatal("SameRepairTarget accepted differing effect key")
	}
	diffBy := same
	diffBy.RequestedBy = "p-2"
	if SameRepairTarget(base, "dig-1", diffBy, "dig-1") {
		t.Fatal("SameRepairTarget accepted differing RequestedBy")
	}

	// CombineSideAssessments keeps stricter verdict, sanitizes reasons, and keeps tighter expiry/age.
	comb1 := CombineSideAssessments("runtime",
		SideAssessment{Verdict: VerdictAllow, ExpiresAt: now.Add(10 * time.Second)},
		SideAssessment{Verdict: VerdictAllow, ExpiresAt: now.Add(5 * time.Second), ObservedAt: now.Add(-2 * time.Second), MaxAge: 8 * time.Second},
		now,
	)
	if comb1.Verdict != VerdictAllow || !comb1.ExpiresAt.Equal(now.Add(5*time.Second)) || comb1.MaxAge != 8*time.Second {
		t.Fatalf("dual allow combine = %+v", comb1)
	}
	comb2 := CombineSideAssessments("runtime",
		SideAssessment{Verdict: VerdictAllow},
		SideAssessment{Verdict: VerdictRefuse, Reason: "\u212a Bearer tok-1"},
		now,
	)
	if comb2.Verdict != VerdictRefuse || strings.Contains(comb2.Reason, "tok-1") {
		t.Fatalf("allow+refuse combine = %+v", comb2)
	}
	comb3 := CombineSideAssessments("runtime",
		SideAssessment{Verdict: VerdictStale, Reason: "old"},
		SideAssessment{Verdict: VerdictRefuse, Reason: "denied"},
		now,
	)
	if comb3.Verdict != VerdictStale || !strings.Contains(comb3.Reason, "old") || !strings.Contains(comb3.Reason, "denied") {
		t.Fatalf("stale+refuse combine = %+v", comb3)
	}

	// Identical pointer instance deduplicates; distinct closures sharing code are both evaluated.
	ca := &countingAuthority{side: SideAssessment{Verdict: VerdictAllow, Reason: "ok"}}
	cb := &countingAuthority{side: SideAssessment{Verdict: VerdictAllow, Reason: "ok"}}
	nowFn := func() time.Time { return now }
	_ = IntersectAuthorities(ca, ca, nowFn).CheckAuthority(t.Context(), AuthorityRequest{})
	if ca.calls != 1 {
		t.Fatalf("same pointer calls = %d, want 1", ca.calls)
	}
	_ = IntersectAuthorities(ca, cb, nowFn).CheckAuthority(t.Context(), AuthorityRequest{})
	if ca.calls != 2 || cb.calls != 1 {
		t.Fatalf("distinct pointer calls = (%d, %d), want (2, 1)", ca.calls, cb.calls)
	}
	mkClosure := func(v AuthorityVerdict) RuntimeAuthority {
		return RuntimeAuthorityFunc(func(context.Context, AuthorityRequest) SideAssessment {
			return SideAssessment{Verdict: v, Reason: "closure-" + string(v)}
		})
	}
	if got := IntersectAuthorities(mkClosure(VerdictAllow), mkClosure(VerdictRefuse), nowFn).CheckAuthority(t.Context(), AuthorityRequest{}); got.Verdict != VerdictRefuse {
		t.Fatalf("distinct closures sharing compiled code were conflated: %+v", got)
	}

	// Value-receiver structs holding uncomparable dynamic fields (slice/map/func) must not
	// panic on intersection and must evaluate and combine both checkers' decisions.
	var cA, cB int
	na := nestedMetaAuthority{Metadata: []string{"x"}, side: SideAssessment{Verdict: VerdictAllow, Reason: "ok"}, calls: &cA}
	nb := nestedMetaAuthority{Metadata: []string{"x"}, side: SideAssessment{Verdict: VerdictRefuse, Reason: "meta_denied"}, calls: &cB}
	if res := IntersectAuthorities(na, nb, nowFn).CheckAuthority(t.Context(), AuthorityRequest{}); res.Verdict != VerdictRefuse || res.Reason != "meta_denied" || cA != 1 || cB != 1 {
		t.Fatalf("nested slice allow+refuse = (%+v, calls=%d/%d), want refuse/meta_denied 1/1", res, cA, cB)
	}
	cA, cB = 0, 0
	r1 := nestedMetaAuthority{Metadata: []string{"x"}, side: SideAssessment{Verdict: VerdictRefuse, Reason: "r1"}, calls: &cA}
	r2 := nestedMetaAuthority{Metadata: []string{"x"}, side: SideAssessment{Verdict: VerdictRefuse, Reason: "r2"}, calls: &cB}
	if res := IntersectAuthorities(r1, r2, nowFn).CheckAuthority(t.Context(), AuthorityRequest{}); res.Verdict != VerdictRefuse || !strings.Contains(res.Reason, "r1") || !strings.Contains(res.Reason, "r2") || cA != 1 || cB != 1 {
		t.Fatalf("nested slice refuse+refuse = (%+v, calls=%d/%d), want refuse retaining both", res, cA, cB)
	}
	cA, cB = 0, 0
	a1 := nestedMetaAuthority{Metadata: []string{"x"}, side: SideAssessment{Verdict: VerdictAllow, ExpiresAt: now.Add(5 * time.Second)}, calls: &cA}
	a2 := nestedMetaAuthority{Metadata: []string{"x"}, side: SideAssessment{Verdict: VerdictAllow, ExpiresAt: now.Add(2 * time.Second)}, calls: &cB}
	if res := IntersectAuthorities(a1, a2, nowFn).CheckAuthority(t.Context(), AuthorityRequest{}); res.Verdict != VerdictAllow || !res.ExpiresAt.Equal(now.Add(2*time.Second)) || cA != 1 || cB != 1 {
		t.Fatalf("nested slice allow+allow = (%+v, calls=%d/%d), want allow with tighter expiry", res, cA, cB)
	}
	cA, cB = 0, 0
	m1 := nestedMetaAuthority{Metadata: map[string]int{"k": 1}, side: SideAssessment{Verdict: VerdictAllow}, calls: &cA}
	f1 := nestedMetaAuthority{Metadata: func() {}, side: SideAssessment{Verdict: VerdictStale, Reason: "stale_fn"}, calls: &cB}
	if res := IntersectAuthorities(m1, f1, nowFn).CheckAuthority(t.Context(), AuthorityRequest{}); res.Verdict != VerdictStale || cA != 1 || cB != 1 {
		t.Fatalf("nested map+func = (%+v, calls=%d/%d), want stale 1/1", res, cA, cB)
	}
	// Identical pointer to uncomparable-payload struct deduplicates without panic; distinct pointers both run.
	cPtr := 0
	pa := &nestedMetaAuthority{Metadata: []string{"x"}, side: SideAssessment{Verdict: VerdictAllow}, calls: &cPtr}
	pb := &nestedMetaAuthority{Metadata: []string{"x"}, side: SideAssessment{Verdict: VerdictAllow}, calls: &cPtr}
	_ = IntersectAuthorities(pa, pa, nowFn).CheckAuthority(t.Context(), AuthorityRequest{})
	if cPtr != 1 {
		t.Fatalf("same pointer nested slice calls = %d, want 1", cPtr)
	}
	_ = IntersectAuthorities(pa, pb, nowFn).CheckAuthority(t.Context(), AuthorityRequest{})
	if cPtr != 3 {
		t.Fatalf("distinct pointer nested slice calls = %d, want 3", cPtr)
	}
	// Zero-sized struct pointers are never conflated via shared runtime.zerobase address.
	zeroSizedAuthCalls = 0
	za, zb := &zeroSizedAuthority{}, &zeroSizedAuthority{}
	_ = IntersectAuthorities(za, zb, nowFn).CheckAuthority(t.Context(), AuthorityRequest{})
	if zeroSizedAuthCalls != 2 {
		t.Fatalf("zero-sized pointer calls = %d, want 2", zeroSizedAuthCalls)
	}

	// ClampAssessmentExpiry tightens only to earlier non-zero expiry.
	if c := ClampAssessmentExpiry(SideAssessment{Verdict: VerdictAllow}, now.Add(time.Second)); !c.ExpiresAt.Equal(now.Add(time.Second)) {
		t.Fatalf("clamp zero expiry = %+v", c)
	}
	if c := ClampAssessmentExpiry(SideAssessment{Verdict: VerdictAllow, ExpiresAt: now.Add(time.Second)}, now.Add(5*time.Second)); !c.ExpiresAt.Equal(now.Add(time.Second)) {
		t.Fatalf("clamp later expiry loosened bound: %+v", c)
	}
	if c := ClampAssessmentExpiry(SideAssessment{Verdict: VerdictAllow, ExpiresAt: now.Add(5 * time.Second)}, now.Add(time.Second)); !c.ExpiresAt.Equal(now.Add(time.Second)) {
		t.Fatalf("clamp earlier expiry = %+v", c)
	}

	// IntersectAuthorities resamples nowFn after both checks complete.
	cur := now
	first := RuntimeAuthorityFunc(func(context.Context, AuthorityRequest) SideAssessment {
		return SideAssessment{Verdict: VerdictAllow, Reason: "first_ok", ExpiresAt: now.Add(time.Second)}
	})
	second := RuntimeAuthorityFunc(func(context.Context, AuthorityRequest) SideAssessment {
		cur = now.Add(2 * time.Second)
		return SideAssessment{Verdict: VerdictAllow, Reason: "second_ok"}
	})
	if inter := IntersectAuthorities(first, second, func() time.Time { return cur }).CheckAuthority(t.Context(), AuthorityRequest{}); inter.Verdict != VerdictStale || inter.Reason != "runtime_authority_expired_at_boundary" {
		t.Fatalf("intersect clock advance = %+v, want stale/expired", inter)
	}

	// ProbeReviewPortAuthority resamples NowFn after SnapshotReviews returns.
	probeNow := now
	probePort := &stubAuthPort{
		snap: evnectere.ReviewSnapshot{
			CapturedAt:      now,
			HighWaterCursor: "seq:9",
		},
		onSnap: func() { probeNow = now.Add(2 * time.Second) },
	}
	scope := evnectere.ReviewScope{Namespace: "t1", SwarmID: "swm-1", CallerPrincipal: "ada"}
	if pr := ProbeReviewPortAuthority(t.Context(), probePort, scope, PortAuthorityOptions{
		Now: now, NowFn: func() time.Time { return probeNow }, MaxAge: time.Second,
	}); pr.Verdict != VerdictStale || pr.Reason != "runtime_snapshot_stale_at_boundary" {
		t.Fatalf("probe clock advance = %+v, want stale/snapshot", pr)
	}

	// AuthorityError carries Veto outcome for unwrap and formatted message when Ada is stale.
	holdVeto := EvaluateDualVeto(DutyCommitted,
		SideAssessment{Verdict: VerdictStale, Reason: "ada_authority_expired_at_boundary"},
		SideAssessment{Verdict: VerdictAllow, Reason: "ok"},
		now,
	)
	ae := NewAuthorityError(SideAssessment{Verdict: VerdictAllow, Reason: "ok"})
	ae.Veto = &holdVeto
	if !errors.Is(ae, ErrRuntimeAuthorityUnavailable) || errors.Is(ae, ErrRuntimeAuthorityDenied) {
		t.Fatalf("AuthorityError unwrap for Ada stale hold = %v", ae.Unwrap())
	}
	if !strings.Contains(ae.Error(), "(hold)") || !strings.Contains(ae.Error(), "ada_authority_expired_at_boundary") {
		t.Fatalf("AuthorityError.Error() = %q", ae.Error())
	}
	staleRefuseVeto := EvaluateDualVeto(DutyCommitted,
		SideAssessment{Verdict: VerdictStale, Reason: "ada_authority_expired_at_boundary"},
		SideAssessment{Verdict: VerdictRefuse, Reason: "late_deny"},
		now,
	)
	ae2 := NewAuthorityError(SideAssessment{Verdict: VerdictRefuse, Reason: "late_deny"})
	ae2.Veto = &staleRefuseVeto
	if !errors.Is(ae2, ErrRuntimeAuthorityUnavailable) || errors.Is(ae2, ErrRuntimeAuthorityDenied) || !strings.Contains(ae2.Error(), "(hold)") {
		t.Fatalf("AuthorityError for stale+refuse = (%q, %v)", ae2.Error(), ae2.Unwrap())
	}
}
