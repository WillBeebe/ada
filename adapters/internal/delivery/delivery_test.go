package delivery_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada/adapters/internal/delivery"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/memory"
)

func TestLoopbackHostAndURLValidation(t *testing.T) {
	t.Parallel()

	loopbackHosts := []string{
		"localhost",
		"LOCALHOST",
		"localhost.",
		"worker.localhost",
		"127.0.0.1",
		"127.0.0.42",
		"127.0.0.1:8080",
		"::1",
		"[::1]",
		"[::1]:8443",
		"::1%lo0",
		"::ffff:127.0.0.1",
	}
	for _, host := range loopbackHosts {
		if !delivery.IsLoopbackHost(host) {
			t.Errorf("IsLoopbackHost(%q) = false, want true", host)
		}
	}

	nonLoopback := []string{
		"",
		"   ",
		"notlocalhost",
		"localhost.example.com",
		"example.com",
		"10.0.0.1:80",
		"0.0.0.0",
		"[2001:db8::1]",
	}
	for _, host := range nonLoopback {
		if delivery.IsLoopbackHost(host) {
			t.Errorf("IsLoopbackHost(%q) = true, want false", host)
		}
	}

	if _, err := delivery.ValidateLoopbackURL("http://127.0.0.1:8080/api"); err != nil {
		t.Fatalf("ValidateLoopbackURL loopback http: %v", err)
	}
	if _, err := delivery.ValidateLoopbackURL("https://[::1]:9443"); err != nil {
		t.Fatalf("ValidateLoopbackURL loopback https: %v", err)
	}
	if _, err := delivery.ValidateLoopbackURL("https://remote.example.com"); !errors.Is(err, delivery.ErrInsecureRemoteURL) {
		t.Fatalf("ValidateLoopbackURL remote https err = %v, want ErrInsecureRemoteURL", err)
	}
	if _, err := delivery.ValidateTransportURL("http://remote.example.com", true); !errors.Is(err, delivery.ErrInsecureRemoteURL) {
		t.Fatalf("ValidateTransportURL remote http err = %v, want ErrInsecureRemoteURL", err)
	}
	if _, err := delivery.ValidateTransportURL("https://remote.example.com/port", true); err != nil {
		t.Fatalf("ValidateTransportURL remote https with allowRemoteHTTPS: %v", err)
	}
	if _, err := delivery.ValidateTransportURL("http://user:pass@127.0.0.1:8080", true); !errors.Is(err, delivery.ErrInvalidURL) {
		t.Fatalf("ValidateTransportURL embedded credentials err = %v, want ErrInvalidURL", err)
	}
	if _, err := delivery.ValidateTransportURL("file:///etc/passwd", true); !errors.Is(err, delivery.ErrInvalidURL) {
		t.Fatalf("ValidateTransportURL file scheme err = %v, want ErrInvalidURL", err)
	}
	if _, err := delivery.ValidateTransportURL("   ", true); !errors.Is(err, delivery.ErrInvalidURL) {
		t.Fatalf("ValidateTransportURL empty err = %v, want ErrInvalidURL", err)
	}
}

func TestBearerAuthRejectionAndMiddlewareRoundTrip(t *testing.T) {
	t.Parallel()

	if tok, ok := delivery.ParseBearerToken("  bearer   tok-123  "); !ok || tok != "tok-123" {
		t.Fatalf("ParseBearerToken(case-insensitive) = (%q, %v), want (tok-123, true)", tok, ok)
	}
	for _, bad := range []string{"", "Basic abc", "Bearer", "Bearer   ", "Bearer two parts"} {
		if tok, ok := delivery.ParseBearerToken(bad); ok {
			t.Fatalf("ParseBearerToken(%q) = (%q, true), want false", bad, tok)
		}
	}
	if delivery.EqualSecret("", "") || delivery.EqualSecret("abc", "") || delivery.EqualSecret("abc", "abd") {
		t.Fatal("EqualSecret accepted empty or mismatched secret")
	}
	if !delivery.EqualSecret("secret-xyz", "secret-xyz") {
		t.Fatal("EqualSecret rejected identical secret")
	}

	var sawPrincipal string
	handler := delivery.RequireBearerMiddleware(
		delivery.BearerAuthConfig{
			Token:       "top-secret",
			ScopeHeader: evnectere.HeaderReviewSwarmID,
			AllowedPrincipals: map[string][]string{
				"worker-a": {"swarm-1"},
				"admin":    {"*"},
			},
			RequirePrincipal: true,
		},
		func(r *http.Request) string {
			return r.URL.Query().Get("swarm_id")
		},
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p, ok := delivery.PrincipalFromContext(r.Context())
			if !ok {
				t.Error("PrincipalFromContext returned ok=false inside authorized handler")
			}
			sawPrincipal = p
			_ = delivery.WriteJSON(w, http.StatusOK, map[string]string{"principal": p}, 4096)
		}),
	)

	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	// 1. Missing/wrong bearer token -> 401 ErrUnauthorized
	unauthClient, err := delivery.NewLoopbackClient(delivery.LoopbackClientConfig{
		BaseURL:     srv.URL,
		BearerToken: "wrong-token",
		Principal:   "worker-a",
	})
	if err != nil {
		t.Fatalf("NewLoopbackClient: %v", err)
	}
	var out map[string]string
	status, _, err := unauthClient.DoJSON(context.Background(), http.MethodGet, "/check?swarm_id=swarm-1", nil, nil, &out, delivery.DecodeOptions{})
	if status != http.StatusUnauthorized || !errors.Is(err, delivery.ErrUnauthorized) || !delivery.IsAuthError(err) {
		t.Fatalf("wrong bearer = (%d, %v), want 401 ErrUnauthorized", status, err)
	}

	// 2. Missing principal header -> 401 ErrUnauthorized
	noPrincipalClient, err := delivery.NewLoopbackClient(delivery.LoopbackClientConfig{
		BaseURL:     srv.URL,
		BearerToken: "top-secret",
	})
	if err != nil {
		t.Fatalf("NewLoopbackClient: %v", err)
	}
	status, _, err = noPrincipalClient.DoJSON(context.Background(), http.MethodGet, "/check?swarm_id=swarm-1", nil, nil, &out, delivery.DecodeOptions{})
	if status != http.StatusUnauthorized || !errors.Is(err, delivery.ErrUnauthorized) {
		t.Fatalf("missing principal = (%d, %v), want 401 ErrUnauthorized", status, err)
	}

	// 3. Unlisted principal -> 403 ErrForbidden
	unlistedClient, err := delivery.NewLoopbackClient(delivery.LoopbackClientConfig{
		BaseURL:     srv.URL,
		BearerToken: "top-secret",
		Principal:   "intruder",
	})
	if err != nil {
		t.Fatalf("NewLoopbackClient: %v", err)
	}
	status, _, err = unlistedClient.DoJSON(context.Background(), http.MethodGet, "/check?swarm_id=swarm-1", nil, nil, &out, delivery.DecodeOptions{})
	if status != http.StatusForbidden || !errors.Is(err, delivery.ErrForbidden) || !delivery.IsAuthError(err) {
		t.Fatalf("unlisted principal = (%d, %v), want 403 ErrForbidden", status, err)
	}

	// 4. Scope denied -> 403 ErrForbidden
	goodClient, err := delivery.NewLoopbackClient(delivery.LoopbackClientConfig{
		BaseURL:     srv.URL,
		BearerToken: "top-secret",
		Principal:   "worker-a",
	})
	if err != nil {
		t.Fatalf("NewLoopbackClient: %v", err)
	}
	status, _, err = goodClient.DoJSON(context.Background(), http.MethodGet, "/check?swarm_id=swarm-2", nil, nil, &out, delivery.DecodeOptions{})
	if status != http.StatusForbidden || !errors.Is(err, delivery.ErrForbidden) {
		t.Fatalf("scope denied = (%d, %v), want 403 ErrForbidden", status, err)
	}

	// 5. Scope header mismatch -> 403 ErrForbidden
	status, _, err = goodClient.DoJSON(
		context.Background(),
		http.MethodGet,
		"/check?swarm_id=swarm-1",
		map[string]string{evnectere.HeaderReviewSwarmID: "swarm-other"},
		nil,
		&out,
		delivery.DecodeOptions{},
	)
	if status != http.StatusForbidden || !errors.Is(err, delivery.ErrForbidden) {
		t.Fatalf("scope header mismatch = (%d, %v), want 403 ErrForbidden", status, err)
	}

	// 6. Empty allowlist fails closed unless AllowAnyPrincipal is explicitly enabled
	reqFailClosed := httptest.NewRequest(http.MethodGet, "/x", nil)
	reqFailClosed.Header.Set("Authorization", "Bearer top-secret")
	reqFailClosed.Header.Set(evnectere.HeaderReviewPrincipal, "anyone")
	_, st, err := delivery.AuthorizeBearerRequest(reqFailClosed, "swarm-1", delivery.BearerAuthConfig{
		Token:            "top-secret",
		RequirePrincipal: true,
	})
	if st != http.StatusForbidden || !errors.Is(err, delivery.ErrForbidden) {
		t.Fatalf("empty allowlist = (%d, %v), want 403 ErrForbidden", st, err)
	}

	// 7. Authorized request -> 200 OK
	status, _, err = goodClient.DoJSON(
		context.Background(),
		http.MethodGet,
		"/check?swarm_id=swarm-1",
		map[string]string{evnectere.HeaderReviewSwarmID: "swarm-1"},
		nil,
		&out,
		delivery.DecodeOptions{DisallowUnknownFields: true},
	)
	if err != nil || status != http.StatusOK || out["principal"] != "worker-a" || sawPrincipal != "worker-a" {
		t.Fatalf("authorized call = (%d, %v, out=%v, saw=%q), want 200 principal=worker-a", status, err, out, sawPrincipal)
	}
}

func TestLoopbackClientDisablesRedirects(t *testing.T) {
	t.Parallel()

	var hitTarget atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hitTarget.Store(true)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(target.Close)

	redir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	t.Cleanup(redir.Close)

	client, err := delivery.NewLoopbackClient(delivery.LoopbackClientConfig{
		BaseURL:     redir.URL,
		BearerToken: "secret-token",
	})
	if err != nil {
		t.Fatalf("NewLoopbackClient: %v", err)
	}
	_, _, err = client.DoRaw(context.Background(), http.MethodGet, "/start", nil, nil)
	if err == nil {
		t.Fatal("expected redirect error, got nil")
	}
	if hitTarget.Load() {
		t.Fatal("redirect target was contacted despite disabled redirects")
	}
}

func TestBoundedJSONDecodeEncodeAndHTTPLimits(t *testing.T) {
	t.Parallel()

	type sample struct {
		Name string `json:"name"`
	}

	exact := []byte(`{"name":"ok"}`)
	var got sample
	if err := delivery.DecodeBoundedJSONBytes(exact, &got, delivery.DecodeOptions{MaxBytes: int64(len(exact))}); err != nil {
		t.Fatalf("exact limit decode failed: %v", err)
	}
	if got.Name != "ok" {
		t.Fatalf("got.Name = %q, want ok", got.Name)
	}

	if err := delivery.DecodeBoundedJSON(bytes.NewReader(exact), &got, delivery.DecodeOptions{MaxBytes: int64(len(exact) - 1)}); !errors.Is(err, delivery.ErrPayloadTooLarge) {
		t.Fatalf("oversize reader err = %v, want ErrPayloadTooLarge", err)
	}
	if err := delivery.DecodeBoundedJSONBytes(exact, &got, delivery.DecodeOptions{MaxBytes: int64(len(exact) - 1)}); !errors.Is(err, delivery.ErrPayloadTooLarge) {
		t.Fatalf("oversize bytes err = %v, want ErrPayloadTooLarge", err)
	}

	// Regression: math.MaxInt64 must saturate rather than wrapping limit+1 negative.
	maxRaw, err := delivery.ReadBoundedBytes(strings.NewReader("{}"), math.MaxInt64)
	if err != nil || string(maxRaw) != "{}" {
		t.Fatalf("ReadBoundedBytes(MaxInt64) = (%q, %v), want ({}, nil)", maxRaw, err)
	}
	if err := delivery.DecodeBoundedJSON(strings.NewReader(`{"name":"max"}`), &got, delivery.DecodeOptions{MaxBytes: math.MaxInt64}); err != nil || got.Name != "max" {
		t.Fatalf("DecodeBoundedJSON(MaxInt64) = (%+v, %v), want (name=max, nil)", got, err)
	}

	for name, raw := range map[string]string{
		"empty":     "   \n",
		"truncated": `{"name":"unterminated`,
		"null":      `null`,
	} {
		err := delivery.DecodeBoundedJSONBytes([]byte(raw), &got, delivery.DecodeOptions{RejectNull: true})
		if !errors.Is(err, delivery.ErrMalformedJSON) {
			t.Errorf("%s: err = %v, want ErrMalformedJSON", name, err)
		}
	}

	if err := delivery.DecodeBoundedJSONBytes([]byte(`{"name":"ok","extra":1}`), &got, delivery.DecodeOptions{DisallowUnknownFields: true}); !errors.Is(err, delivery.ErrMalformedJSON) {
		t.Fatalf("unknown field err = %v, want ErrMalformedJSON", err)
	}

	if err := delivery.DecodeBoundedJSONBytes([]byte(`{"name":"ok"}{"name":"two"}`), &got, delivery.DecodeOptions{}); !errors.Is(err, delivery.ErrTrailingJSONData) {
		t.Fatalf("second json value err = %v, want ErrTrailingJSONData", err)
	}
	errTrailingGarbage := delivery.DecodeBoundedJSONBytes([]byte(`{"name":"ok"} junk`), &got, delivery.DecodeOptions{})
	if !errors.Is(errTrailingGarbage, delivery.ErrTrailingJSONData) || !errors.Is(errTrailingGarbage, delivery.ErrMalformedJSON) {
		t.Fatalf("trailing garbage err = %v, want ErrTrailingJSONData + ErrMalformedJSON", errTrailingGarbage)
	}

	// Prefix decoding preserves plain-text legacy payloads while strictly validating JSON objects.
	decoded, err := delivery.DecodeJSONObjectPrefix("  legacy-text  ", &got, delivery.DecodeOptions{})
	if decoded || err != nil {
		t.Fatalf("legacy string DecodeJSONObjectPrefix = (%v, %v), want (false, nil)", decoded, err)
	}
	decoded, err = delivery.DecodeJSONObjectPrefix(`  {"name": 123} `, &got, delivery.DecodeOptions{})
	if !decoded || !errors.Is(err, delivery.ErrMalformedJSON) {
		t.Fatalf("bad JSON object DecodeJSONObjectPrefix = (%v, %v), want (true, ErrMalformedJSON)", decoded, err)
	}
	decoded, err = delivery.DecodeJSONObjectPrefix(`  {"name": "ada"} `, &got, delivery.DecodeOptions{DisallowUnknownFields: true})
	if !decoded || err != nil || got.Name != "ada" {
		t.Fatalf("valid JSON object DecodeJSONObjectPrefix = (%v, %v, %+v), want (true, nil, ada)", decoded, err, got)
	}

	// Encode cap + WriteJSON must fail before writing response headers.
	if _, err := delivery.EncodeBoundedJSON(sample{Name: "abcdef"}, 5); !errors.Is(err, delivery.ErrPayloadTooLarge) {
		t.Fatalf("EncodeBoundedJSON oversize err = %v, want ErrPayloadTooLarge", err)
	}
	rec := httptest.NewRecorder()
	if err := delivery.WriteJSON(rec, http.StatusCreated, sample{Name: "abcdef"}, 5); !errors.Is(err, delivery.ErrPayloadTooLarge) {
		t.Fatalf("WriteJSON oversize err = %v, want ErrPayloadTooLarge", err)
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("WriteJSON wrote %d bytes on error, want 0", rec.Body.Len())
	}

	// HTTP response exceeding client MaxResponseBytes -> ErrResponseTooLarge
	bigSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":"` + strings.Repeat("a", 256) + `"}`))
	}))
	t.Cleanup(bigSrv.Close)

	smallClient, err := delivery.NewLoopbackClient(delivery.LoopbackClientConfig{
		BaseURL:          bigSrv.URL,
		MaxResponseBytes: 64,
	})
	if err != nil {
		t.Fatalf("NewLoopbackClient: %v", err)
	}
	_, _, err = smallClient.DoRaw(context.Background(), http.MethodGet, "/", nil, nil)
	if !errors.Is(err, delivery.ErrResponseTooLarge) {
		t.Fatalf("oversize HTTP response err = %v, want ErrResponseTooLarge", err)
	}
}

func TestConflictStatusAndRepairOutcomeClassification(t *testing.T) {
	t.Parallel()

	statusCases := []struct {
		status    int
		wantClass delivery.StatusClass
		retryable bool
	}{
		{http.StatusOK, delivery.StatusOK, false},
		{http.StatusNoContent, delivery.StatusOK, false},
		{http.StatusBadRequest, delivery.StatusInvalid, false},
		{http.StatusUnprocessableEntity, delivery.StatusInvalid, false},
		{http.StatusUnauthorized, delivery.StatusUnauthorized, false},
		{http.StatusForbidden, delivery.StatusForbidden, false},
		{http.StatusNotFound, delivery.StatusNotFound, false},
		{http.StatusConflict, delivery.StatusConflict, false},
		{http.StatusPreconditionFailed, delivery.StatusConflict, false},
		{http.StatusRequestEntityTooLarge, delivery.StatusTooLarge, false},
		{http.StatusTooManyRequests, delivery.StatusTransient, true},
		{http.StatusServiceUnavailable, delivery.StatusTransient, true},
		{http.StatusGatewayTimeout, delivery.StatusTransient, true},
		{http.StatusNotImplemented, delivery.StatusUnsupported, false},
		{http.StatusInternalServerError, delivery.StatusServerError, false},
		{http.StatusFound, delivery.StatusUnknown, false},
	}
	for _, tc := range statusCases {
		if got := delivery.ClassifyHTTPStatus(tc.status); got != tc.wantClass {
			t.Errorf("ClassifyHTTPStatus(%d) = %q, want %q", tc.status, got, tc.wantClass)
		}
		if got := delivery.IsRetryableStatus(tc.status); got != tc.retryable {
			t.Errorf("IsRetryableStatus(%d) = %v, want %v", tc.status, got, tc.retryable)
		}
	}

	if got := delivery.ClassifyErrorKind(contract.ErrKindConflict); got != delivery.StatusConflict {
		t.Errorf("ClassifyErrorKind(ErrKindConflict) = %q, want conflict", got)
	}
	if got := delivery.ClassifyErrorKind(contract.ErrKindDenied); got != delivery.StatusForbidden {
		t.Errorf("ClassifyErrorKind(ErrKindDenied) = %q, want forbidden", got)
	}
	if got := delivery.ClassifyErrorKind(contract.ErrKindTransient); got != delivery.StatusTransient {
		t.Errorf("ClassifyErrorKind(ErrKindTransient) = %q, want transient", got)
	}

	errRec := httptest.NewRecorder()
	if werr := delivery.WriteErrorJSON(errRec, http.StatusConflict, contract.NewError(contract.ErrKindConflict, contract.ReasonStaleEpoch, "stale")); werr != nil {
		t.Fatalf("WriteErrorJSON: %v", werr)
	}
	if errRec.Code != http.StatusConflict {
		t.Fatalf("WriteErrorJSON status = %d, want 409", errRec.Code)
	}
	if roundTrip := delivery.ClassifyHTTPResponseError(errRec.Code, errRec.Body.Bytes()); !delivery.IsConflictError(roundTrip) || !contract.IsReason(roundTrip, contract.ReasonStaleEpoch) {
		t.Fatalf("WriteErrorJSON round-trip = %v, want conflict+ReasonStaleEpoch", roundTrip)
	}

	envRaw, _ := json.Marshal(delivery.HTTPErrorEnvelope{
		Error:  "epoch stale",
		Kind:   contract.ErrKindConflict,
		Reason: contract.ReasonStaleEpoch,
	})
	conflictErr := delivery.ClassifyHTTPResponseError(http.StatusConflict, envRaw)
	if !delivery.IsConflictError(conflictErr) || !contract.IsKind(conflictErr, contract.ErrKindConflict) || !contract.IsReason(conflictErr, contract.ReasonStaleEpoch) {
		t.Fatalf("ClassifyHTTPResponseError(409) = %v, want conflict + ReasonStaleEpoch", conflictErr)
	}
	if delivery.HTTPStatusForError(conflictErr) != http.StatusConflict {
		t.Fatalf("HTTPStatusForError(conflictErr) = %d, want 409", delivery.HTTPStatusForError(conflictErr))
	}

	transientErr := delivery.ClassifyHTTPResponseError(http.StatusServiceUnavailable, nil)
	if !delivery.IsTransientError(transientErr) {
		t.Fatalf("IsTransientError(503) = false, want true (err=%v)", transientErr)
	}
	if delivery.IsTransientError(context.Canceled) {
		t.Fatal("IsTransientError(context.Canceled) = true, want false")
	}

	internalErr := delivery.ClassifyHTTPResponseError(http.StatusInternalServerError, nil)
	if !errors.Is(internalErr, delivery.ErrUnknownOutcome) || delivery.IsTransientError(internalErr) {
		t.Fatalf("ClassifyHTTPResponseError(500) = %v, want ErrUnknownOutcome & non-transient", internalErr)
	}

	// RepairOutcome classification: fail-closed on Unknown/unrecognized and canonical digest conflicts.
	cls, err := delivery.ClassifyRepairOutcome(evnectere.RepairPendingSlotResult{
		EffectKey:       "rr_1",
		CanonicalDigest: "candig-1234",
		ReceiptDigest:   "recdig-9999",
		Outcome:         evnectere.RepairApplied,
	}, "candig-1234")
	if err != nil || !cls.Settled || cls.Kind != delivery.OutcomeApplied || cls.DigestToken != "recdig-9999" || delivery.OutcomeToLookup(cls, false) != effect.Applied {
		t.Fatalf("RepairApplied classification = (%+v, %v)", cls, err)
	}

	clsFilled, err := delivery.ClassifyRepairOutcome(evnectere.RepairPendingSlotResult{
		CanonicalDigest: "candig-abcd",
		Outcome:         evnectere.RepairAlreadyFilled,
	}, "")
	if err != nil || !clsFilled.Settled || clsFilled.DigestToken != "candig-abcd" {
		t.Fatalf("RepairAlreadyFilled classification = (%+v, %v)", clsFilled, err)
	}

	clsSup, err := delivery.ClassifyRepairOutcome(evnectere.RepairPendingSlotResult{
		EffectKey: "rr_sup",
		Outcome:   evnectere.RepairSuperseded,
	}, "")
	if err != nil || !clsSup.Rejected || delivery.OutcomeToLookup(clsSup, true) != effect.Rejected {
		t.Fatalf("RepairSuperseded classification = (%+v, %v)", clsSup, err)
	}

	clsBlk, err := delivery.ClassifyRepairOutcome(evnectere.RepairPendingSlotResult{
		EffectKey: "rr_blk",
		Outcome:   evnectere.RepairBlocked,
	}, "")
	if err != nil || !clsBlk.Blocked || delivery.OutcomeToLookup(clsBlk, true) != effect.Pending || delivery.OutcomeToLookup(clsBlk, false) != effect.Rejected {
		t.Fatalf("RepairBlocked classification = (%+v, %v)", clsBlk, err)
	}

	for _, badOutcome := range []evnectere.RepairOutcome{evnectere.RepairUnknown, "", evnectere.RepairOutcome("unrecognized_future_state")} {
		if _, err := delivery.ClassifyRepairOutcome(evnectere.RepairPendingSlotResult{Outcome: badOutcome}, ""); !errors.Is(err, delivery.ErrUnknownOutcome) {
			t.Errorf("ClassifyRepairOutcome(%q) err = %v, want ErrUnknownOutcome", badOutcome, err)
		}
	}

	_, err = delivery.ClassifyRepairOutcome(evnectere.RepairPendingSlotResult{
		CanonicalDigest: "actual-dig",
		Outcome:         evnectere.RepairApplied,
	}, "expected-dig")
	if !errors.Is(err, delivery.ErrDigestMismatch) || !delivery.IsConflictError(err) {
		t.Fatalf("digest mismatch err = %v, want ErrDigestMismatch + IsConflictError", err)
	}
}

func TestContextCancellationPreAndInFlight(t *testing.T) {
	t.Parallel()

	if err := delivery.CheckContext(nil); !errors.Is(err, delivery.ErrContextCanceled) {
		t.Fatalf("CheckContext(nil) = %v, want ErrContextCanceled", err)
	}

	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		close(started)
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(func() {
		close(release)
		srv.Close()
	})

	client, err := delivery.NewLoopbackClient(delivery.LoopbackClientConfig{
		BaseURL: srv.URL,
	})
	if err != nil {
		t.Fatalf("NewLoopbackClient: %v", err)
	}

	// Pre-canceled context never touches server.
	preCtx, preCancel := context.WithCancel(context.Background())
	preCancel()
	if _, _, err := client.DoJSON(preCtx, http.MethodGet, "/slow", nil, nil, nil, delivery.DecodeOptions{}); !errors.Is(err, context.Canceled) || !errors.Is(err, delivery.ErrContextCanceled) {
		t.Fatalf("pre-canceled DoJSON err = %v, want context.Canceled + ErrContextCanceled", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("pre-canceled request reached server (%d calls)", calls.Load())
	}
	if op, err := delivery.CheckOperation(context.Background(), "  op-1  "); err != nil || op != "op-1" {
		t.Fatalf("CheckOperation active = (%q, %v), want (op-1, nil)", op, err)
	}
	if _, err := delivery.CheckOperation(preCtx, "op-1"); !errors.Is(err, context.Canceled) {
		t.Fatalf("CheckOperation pre-canceled err = %v, want context.Canceled", err)
	}

	// Expired deadline propagates DeadlineExceeded.
	expiredCtx, expiredCancel := context.WithDeadline(context.Background(), time.Unix(0, 1))
	defer expiredCancel()
	if err := delivery.CheckContext(expiredCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("CheckContext(expired) = %v, want DeadlineExceeded", err)
	}

	// In-flight cancellation aborts blocked request cleanly.
	inFlightCtx, inFlightCancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, _, callErr := client.DoRaw(inFlightCtx, http.MethodPost, "/slow", nil, []byte(`{}`))
		errCh <- callErr
	}()
	<-started
	inFlightCancel()
	if err := <-errCh; !errors.Is(err, context.Canceled) || !errors.Is(err, delivery.ErrContextCanceled) {
		t.Fatalf("in-flight cancel err = %v, want context.Canceled + ErrContextCanceled", err)
	}
}

func TestPlumbingHelpersAndConcurrency(t *testing.T) {
	t.Parallel()

	if op, err := delivery.NormalizeOperationID("  op-123 \n"); err != nil || op != "op-123" {
		t.Fatalf("NormalizeOperationID = (%q, %v), want (op-123, nil)", op, err)
	}
	if _, err := delivery.NormalizeOperationID("   "); !errors.Is(err, delivery.ErrInvalidPayload) {
		t.Fatalf("NormalizeOperationID blank err = %v, want ErrInvalidPayload", err)
	}

	clampCases := []struct {
		def, max, want int64
	}{
		{5, 10, 5},
		{5, 2, 2},
		{5, 0, 5},
		{5, -1, 5},
		{-1, 0, 0},
		{0, 8, 8},
	}
	for _, tc := range clampCases {
		if got := delivery.ClampCost(tc.def, tc.max); got != tc.want {
			t.Errorf("ClampCost(%d, %d) = %d, want %d", tc.def, tc.max, got, tc.want)
		}
	}

	if got := delivery.ShortToken("   ", 12); got != "none" {
		t.Errorf("ShortToken empty = %q, want none", got)
	}
	if got := delivery.ShortToken("0123456789abcdef9999", 16); got != "0123456789abcdef" {
		t.Errorf("ShortToken(16) = %q", got)
	}
	if got := delivery.ShortToken("0123456789abcdef", 12); got != "0123456789ab" {
		t.Errorf("ShortToken(12) = %q", got)
	}

	if got := delivery.SanitizeToken("  .hello/world! ", "fb"); got != "hello_world" {
		t.Errorf("SanitizeToken = %q, want hello_world", got)
	}
	if got := delivery.SanitizeToken("...", "fb"); got != "fb" {
		t.Errorf("SanitizeToken dots = %q, want fb", got)
	}
	if got := delivery.SanitizeToken(strings.Repeat("x", 150), "fb"); len(got) != 120 {
		t.Errorf("SanitizeToken len = %d, want 120", len(got))
	}

	rec := delivery.BuildReceipt(delivery.ReceiptSpec{
		OperationID: "  op-99 ",
		Prefix:      "evtm:",
		Token:       "0123456789abcdefzzzz",
		TokenWidth:  16,
		Applied:     true,
		ActualCost:  3,
	})
	if rec.OperationID != "op-99" || rec.ReceiptRef != "evtm:0123456789abcdef" || !rec.Applied || rec.ActualCost != 3 {
		t.Fatalf("BuildReceipt = %+v", rec)
	}

	req, err := delivery.BuildRepairRequest(delivery.RepairRequestInput{
		SwarmID:               "swm-1",
		DefaultTaskName:       "turnloop-action",
		DefaultSlotID:         "slot-a",
		SubjectDigest:         "dig 1/2",
		SanitizeSubjectDigest: true,
		DefaultReasonRef:      "ada:nectere",
		CallerPrincipal:       "worker-1",
	})
	if err != nil {
		t.Fatalf("BuildRepairRequest: %v", err)
	}
	if req.Scope.SwarmID != "swm-1" || req.Subject.TaskName != "turnloop-action" || req.Slot.SlotID != "slot-a" || req.SubjectDigest != "dig_1_2" || req.ExpectedEpoch != 1 || req.Subject.Generation != 1 || req.ReasonRef != "ada:nectere" {
		t.Fatalf("unexpected BuildRepairRequest result: %+v", req)
	}
	if _, err := delivery.BuildRepairRequest(delivery.RepairRequestInput{
		SwarmID:     "swm-1",
		RequestedBy: "../invalid-traversal",
	}); err == nil {
		t.Fatal("BuildRepairRequest allowed traversal RequestedBy, want Validate error")
	}

	records := []memory.SourceRecord{
		{RecordKey: "k1", Seq: 1},
		{RecordKey: "k2", Seq: 2},
		{RecordKey: "k3", Seq: 3},
	}
	inc := delivery.FilterIncremental(records, memory.PageCursor{
		HighWaterSeq: 2,
		OpenKeys:     []string{"k1"},
	})
	if len(inc) != 2 || inc[0].RecordKey != "k1" || inc[1].RecordKey != "k3" {
		t.Fatalf("FilterIncremental = %+v, want [k1 k3]", inc)
	}
	page := delivery.SlicePage(inc, -1, 1, "ada.test.v1", "boundary-3")
	if !page.HasMore || page.NextOffset != 1 || len(page.Records) != 1 || page.Records[0].RecordKey != "k1" || page.Schema != "ada.test.v1" {
		t.Fatalf("SlicePage(0,1) = %+v", page)
	}
	page.Records[0].RecordKey = "mutated"
	if inc[0].RecordKey != "k1" {
		t.Fatal("SlicePage aliased caller backing slice")
	}
	endPage := delivery.SlicePage(inc, 5, 10, "ada.test.v1", "boundary-3")
	if endPage.HasMore || endPage.NextOffset != 2 || len(endPage.Records) != 0 {
		t.Fatalf("SlicePage past end = %+v", endPage)
	}
	maxLimPage := delivery.SlicePage(inc, 1, math.MaxInt, "ada.test.v1", "boundary-3")
	if maxLimPage.HasMore || maxLimPage.NextOffset != 2 || len(maxLimPage.Records) != 1 || maxLimPage.Records[0].RecordKey != "k3" {
		t.Fatalf("SlicePage(MaxInt) = %+v, want [k3]", maxLimPage)
	}

	var counter delivery.ExecutionCounter
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				counter.Inc()
				_ = counter.Load()
			}
		}()
	}
	wg.Wait()
	if got := counter.Load(); got != 800 {
		t.Fatalf("ExecutionCounter.Load() = %d, want 800", got)
	}
	counter.Reset()
	if got := counter.Load(); got != 0 {
		t.Fatalf("ExecutionCounter.Load() after Reset = %d, want 0", got)
	}
}
