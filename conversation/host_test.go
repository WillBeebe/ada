package conversation

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada-conversation/capture"
	"github.com/WillBeebe/ada-conversation/features"
	"github.com/WillBeebe/ada-conversation/providers"
	"github.com/WillBeebe/ada-conversation/turn"
)

type countingASRProvider struct {
	inner *turn.FakeWhisper
	calls atomic.Int64
}

func (a *countingASRProvider) ModelID() string { return a.inner.ModelID() }

func (a *countingASRProvider) Recognize(ctx context.Context, req turn.ASRRequest) (turn.ASRResult, error) {
	a.calls.Add(1)
	return a.inner.Recognize(ctx, req)
}

type countingLLMProvider struct {
	inner *turn.FakeQwen
	calls atomic.Int64
}

func (l *countingLLMProvider) ModelID() string { return l.inner.ModelID() }

func (l *countingLLMProvider) Stream(ctx context.Context, req turn.LLMRequest, emit func(string) error) (turn.LLMResult, error) {
	l.calls.Add(1)
	return l.inner.Stream(ctx, req, emit)
}

func TestOpenHostBaselineAndRollbackPreservation(t *testing.T) {
	cfg := DefaultHostConfig()
	cfg.Arm = capture.ArmP300
	cfg.Speculation = true
	cfg.FeatureIDs = []string{"B1"}

	h, err := OpenHost(cfg)
	if err != nil {
		t.Fatalf("OpenHost(B1, P300): %v", err)
	}
	defer h.Close()

	st := h.Status()
	if st.Arm != capture.ArmP300 || !st.Speculation || !st.LegacyModesPreserved {
		t.Fatalf("unexpected status after opt-in: %+v", st)
	}
	if len(st.Features.ActiveFeatures) != 1 || st.Features.ActiveFeatures[0] != "B1" {
		t.Fatalf("expected active feature [B1], got %+v", st.Features.ActiveFeatures)
	}

	if _, err := h.RollbackFeature("B1"); err != nil {
		t.Fatalf("RollbackFeature(B1): %v", err)
	}
	if active := h.Status().Features.ActiveFeatures; len(active) != 0 {
		t.Fatalf("expected zero active features after rollback, got %v", active)
	}

	// Retired A3 / E4 switches must still fail closed.
	for _, retired := range []string{"A3", "E4"} {
		badCfg := DefaultHostConfig()
		badCfg.FeatureIDs = []string{retired}
		if _, err := OpenHost(badCfg); err == nil {
			t.Fatalf("expected retired feature %s to fail closed", retired)
		}
	}

	// ModeRollback must force S0 and clear all speculative switches.
	rbCfg := cfg
	rbCfg.Mode = ModeRollback
	rbHost, err := OpenHost(rbCfg)
	if err != nil {
		t.Fatalf("OpenHost(ModeRollback): %v", err)
	}
	defer rbHost.Close()

	rbStatus := rbHost.Status()
	if rbStatus.Speculation || rbStatus.Arm != capture.ArmS0 || len(rbStatus.Features.ActiveFeatures) != 0 {
		t.Fatalf("ModeRollback did not restore S0 baseline: %+v", rbStatus)
	}
	if !rbStatus.Features.D3Isolated || rbStatus.Features.A3EndpointMS != features.FixedA3EndpointMS || rbStatus.Features.E4LearningEnabled {
		t.Fatalf("ModeRollback drifted foundation guards: %+v", rbStatus.Features)
	}
}

func TestOpenHostSingleSessionOwnerAndProviderLifecycle(t *testing.T) {
	clk := turn.NewRealClock()
	asr := &countingASRProvider{inner: turn.NewFakeWhisper(clk)}
	llm := &countingLLMProvider{inner: turn.NewFakeQwen(clk)}

	cfg := DefaultHostConfig()
	cfg.Clock = clk
	cfg.ASR = asr
	cfg.LLM = llm

	h, err := OpenHost(cfg)
	if err != nil {
		t.Fatalf("OpenHost: %v", err)
	}

	ctx := t.Context()
	s1, err := h.OpenSession("owner-a")
	if err != nil {
		t.Fatalf("OpenSession(owner-a): %v", err)
	}
	if s1.SessionID == "" {
		t.Fatal("expected non-empty session ID")
	}

	// Different owner cannot steal an active session.
	if _, err := h.EnsureSession("owner-b"); !errors.Is(err, ErrOwnerConflict) {
		t.Fatalf("EnsureSession(owner-b) err=%v, want ErrOwnerConflict", err)
	}
	// OpenSession forbids even same owner until ReleaseSession.
	if _, err := h.OpenSession("owner-a"); !errors.Is(err, ErrOwnerConflict) {
		t.Fatalf("second OpenSession(owner-a) err=%v, want ErrOwnerConflict", err)
	}
	// EnsureSession returns same session ID/epoch for active owner.
	same, err := h.EnsureSession("owner-a")
	if err != nil || same.SessionID != s1.SessionID || h.Status().OwnerEpoch != 1 {
		t.Fatalf("EnsureSession(owner-a) = (%+v,%v) status=%+v", same, err, h.Status())
	}

	// Foreign session ID is rejected.
	if _, _, err := h.AskCollected(ctx, turn.AskRequest{
		SessionID: "foreign-session-id",
		TurnID:    turn.NewUUID(),
		Source:    "mic",
		WAV:       turn.MakeSyntheticWAV("hello", 350),
	}); !errors.Is(err, ErrSessionMismatch) {
		t.Fatalf("foreign session Ask err=%v, want ErrSessionMismatch", err)
	}

	events, _, err := h.AskCollected(ctx, turn.AskRequest{
		TurnID: turn.NewUUID(),
		Source: "mic",
		WAV:    turn.MakeSyntheticWAV("owner-a turn", 420),
		Hint:   "owner-a turn",
	})
	if err != nil || len(events) == 0 || events[len(events)-1].Type != turn.EventEnd {
		t.Fatalf("owner-a Ask failed: err=%v events=%d", err, len(events))
	}

	// Release session cleanly and confirm sequential second owner reuses same Engine + providers.
	if err := h.ReleaseSession(ctx); err != nil {
		t.Fatalf("ReleaseSession: %v", err)
	}
	s2, err := h.OpenSession("owner-b")
	if err != nil {
		t.Fatalf("OpenSession(owner-b) after ReleaseSession: %v", err)
	}
	if s2.SessionID == s1.SessionID || h.Status().OwnerEpoch != 2 {
		t.Fatalf("expected fresh session and bumped owner epoch, s1=%q s2=%q status=%+v", s1.SessionID, s2.SessionID, h.Status())
	}
	events2, _, err := h.AskCollected(ctx, turn.AskRequest{
		SessionID: s2.SessionID,
		TurnID:    turn.NewUUID(),
		Source:    "mic",
		WAV:       turn.MakeSyntheticWAV("owner-b turn", 420),
		Hint:      "owner-b turn",
	})
	if err != nil || len(events2) == 0 || events2[len(events2)-1].Type != turn.EventEnd {
		t.Fatalf("owner-b Ask failed: err=%v events=%d", err, len(events2))
	}
	if asr.calls.Load() != 2 || llm.calls.Load() != 2 {
		t.Fatalf("expected single ASR/LLM provider instances invoked once per turn, got asr=%d llm=%d", asr.calls.Load(), llm.calls.Load())
	}

	// Close is idempotent and closes Engine / sessions cleanly.
	if err := h.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := h.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if !h.Status().Closed {
		t.Fatal("expected Status().Closed == true")
	}
	if _, err := h.OpenSession("after-close"); !errors.Is(err, ErrHostClosed) {
		t.Fatalf("OpenSession after Close err=%v, want ErrHostClosed", err)
	}
}

func TestOpenHostLiveFailClosed(t *testing.T) {
	cfg := DefaultLiveHostConfig()
	if _, err := OpenHost(cfg); err == nil {
		t.Fatal("expected Live=true with missing ASR/LLM endpoints to fail closed")
	}

	// Injecting fake/custom providers with Live=true must fail closed.
	cfgWithMocks := DefaultLiveHostConfig()
	cfgWithMocks.ASR = turn.NewFakeWhisper(turn.NewRealClock())
	cfgWithMocks.LLM = turn.NewFakeQwen(turn.NewRealClock())
	if _, err := OpenHost(cfgWithMocks); err == nil {
		t.Fatal("expected Live=true with injected non-live providers to fail closed")
	}

	// Non-loopback live ASR/LLM endpoint rejected unless explicitly enabled.
	cfgRemote := DefaultLiveHostConfig()
	cfgRemote.ASRConfig = providers.LiveASRConfig{Endpoint: "http://example.com:8178/inference"}
	cfgRemote.LLMConfig = providers.LiveLLMConfig{BaseURL: "http://example.com:8080"}
	if _, err := OpenHost(cfgRemote); err == nil {
		t.Fatal("expected non-loopback live endpoints to fail closed")
	}

	// Loopback live test servers initialize cleanly without hitting fake providers.
	asrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer asrSrv.Close()
	llmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer llmSrv.Close()

	liveCfg := DefaultLiveHostConfig()
	liveCfg.ASRConfig = providers.LiveASRConfig{Endpoint: asrSrv.URL}
	liveCfg.LLMConfig = providers.LiveLLMConfig{BaseURL: llmSrv.URL}
	h, err := OpenHost(liveCfg)
	if err != nil {
		t.Fatalf("OpenHost(loopback Live=true): %v", err)
	}
	defer h.Close()
	st := h.Status()
	if !st.Live || st.ASRModel == turn.DefaultWhisperModelID {
		t.Fatalf("expected live provider model ID (no fake fallback), got %+v", st)
	}
}

func TestOpenHostLoopbackServeBearerAuthAndCancellation(t *testing.T) {
	// Reject non-loopback listen addr and missing bearer token in ModeServe.
	badAddr := DefaultHostConfig()
	badAddr.Mode = ModeServe
	badAddr.ListenAddr = "0.0.0.0:8090"
	badAddr.BearerToken = "secret-token"
	if _, err := OpenHost(badAddr); err == nil {
		t.Fatal("expected non-loopback listen addr to fail")
	}

	noTok := DefaultHostConfig()
	noTok.Mode = ModeServe
	if _, err := OpenHost(noTok); !errors.Is(err, ErrBearerTokenRequired) {
		t.Fatalf("missing bearer token err=%v, want ErrBearerTokenRequired", err)
	}

	cfg := DefaultHostConfig()
	cfg.Mode = ModeServe
	cfg.BearerToken = "ada-v02-test-bearer-canary"
	cfg.ListenAddr = "127.0.0.1:0"

	h, err := OpenHost(cfg)
	if err != nil {
		t.Fatalf("OpenHost(ModeServe): %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	readyCh := make(chan HostStatus, 1)
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- h.Serve(ctx, func(st HostStatus) {
			readyCh <- st
		})
	}()

	var ready HostStatus
	select {
	case ready = <-readyCh:
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("timed out waiting for Host.Serve readiness")
	}
	if !ready.Serving || ready.ListenAddr == "" || !ready.SingleSessionOwner {
		cancel()
		t.Fatalf("unexpected ready status: %+v", ready)
	}

	statusRaw, _ := json.Marshal(ready)
	if strings.Contains(string(statusRaw), cfg.BearerToken) {
		cancel()
		t.Fatal("HostStatus exposed bearer token")
	}

	client := &http.Client{Timeout: 5 * time.Second}
	unauthResp, err := client.Get("http://" + ready.ListenAddr + "/health")
	if err != nil {
		cancel()
		t.Fatalf("unauth /health: %v", err)
	}
	// Finish the response before the next request. Leaving it unread lets
	// the transport race a spare connection against server shutdown.
	_, drainErr := io.Copy(io.Discard, unauthResp.Body)
	unauthResp.Body.Close()
	if drainErr != nil {
		cancel()
		t.Fatal(drainErr)
	}
	if unauthResp.StatusCode != http.StatusUnauthorized {
		cancel()
		t.Fatalf("unauth /health status=%d, want 401", unauthResp.StatusCode)
	}

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+ready.ListenAddr+"/health", nil)
	req.Header.Set("Authorization", "Bearer "+cfg.BearerToken)
	authResp, err := client.Do(req)
	if err != nil {
		cancel()
		t.Fatalf("auth /health: %v", err)
	}
	body, _ := io.ReadAll(authResp.Body)
	authResp.Body.Close()
	if authResp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"speculation":false`) {
		cancel()
		t.Fatalf("auth /health status=%d body=%s", authResp.StatusCode, body)
	}

	// Canceling ctx cleanly stops HTTP listener and closes underlying Engine.
	cancel()
	select {
	case serveErr := <-serveErrCh:
		if serveErr != nil {
			t.Fatalf("Serve exit error: %v", serveErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Serve shutdown")
	}

	if !h.Status().Closed {
		t.Fatal("expected Host.Closed == true after Serve exit")
	}
	if sid, _, _ := h.Engine().NewSession("post-cancel"); sid != "" {
		t.Fatalf("underlying Engine not closed on Serve cancel: got session %q", sid)
	}
}
