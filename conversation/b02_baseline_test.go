package conversation_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/ada-conversation/capture"
	"github.com/WillBeebe/ada-conversation/turn"
	"github.com/WillBeebe/ada/conversation"
)

func TestB02_ConversationHostDefaultsOwnershipAndErrors(t *testing.T) {
	const bearerCanary = "b02-host-bearer-canary"
	const hintCanary = "b02-host-hint-canary"

	cfg := conversation.DefaultHostConfig()
	if cfg.Mode != conversation.ModeLocal || cfg.ListenAddr != conversation.DefaultListenAddr || cfg.UserID != conversation.DefaultUserID || cfg.Arm != capture.ArmS0 || cfg.Speculation || cfg.Live {
		t.Fatalf("unexpected DefaultHostConfig: %+v", cfg)
	}

	badCfg := cfg
	badCfg.Mode = conversation.HostMode("bogus")
	if _, err := conversation.OpenHost(badCfg); !errors.Is(err, conversation.ErrInvalidHostMode) {
		t.Fatalf("OpenHost(bogus) err=%v, want ErrInvalidHostMode", err)
	}

	cfg.BearerToken = bearerCanary
	h, err := conversation.OpenHost(cfg)
	if err != nil {
		t.Fatalf("OpenHost(default): %v", err)
	}
	defer h.Close()

	if _, err := h.OpenSession("owner-a"); err != nil {
		t.Fatalf("OpenSession(owner-a): %v", err)
	}
	if _, err := h.OpenSession("owner-b"); !errors.Is(err, conversation.ErrOwnerConflict) {
		t.Fatalf("OpenSession(owner-b) err=%v, want ErrOwnerConflict", err)
	}

	// Capture exact baseline AskCollected behavior on pre-canceled ctx and audit the actual supplied canaries.
	cctx, cancel := context.WithCancel(t.Context())
	cancel()
	stBefore := h.Status()
	events, tel, askErr := h.AskCollected(cctx, turn.AskRequest{
		Version:   turn.ProtocolVersion,
		UserID:    stBefore.OwnerUserID,
		SessionID: stBefore.SessionID,
		TurnID:    turn.NewUUID(),
		Source:    "mic",
		WAV:       turn.MakeSyntheticWAV(hintCanary, 200),
		Hint:      hintCanary,
	})
	if !errors.Is(askErr, context.Canceled) {
		t.Fatalf("AskCollected(canceled) err=%v, want context.Canceled", askErr)
	}
	if len(events) != 1 || events[0].Type != turn.EventError || tel.Disposition != "stopped" {
		t.Fatalf("AskCollected(canceled) observables=(events=%+v, tel.Disposition=%q), want 1 error event and disposition=stopped", events, tel.Disposition)
	}
	t.Logf("b02_host_precancel err=%v events=%d event_type=%s tel_disposition=%q", askErr, len(events), events[0].Type, tel.Disposition)
	if err := turn.AuditTurnTelemetry(tel, bearerCanary, hintCanary); err != nil {
		t.Fatalf("AuditTurnTelemetry leaked supplied canary: %v", err)
	}
	stAfter := h.Status()
	if stAfter.Closed || !stAfter.SingleSessionOwner || stAfter.OwnerUserID != "owner-a" || stAfter.SessionID != stBefore.SessionID || !stAfter.LegacyModesPreserved {
		t.Fatalf("session state corrupted after cancellation: before=%+v after=%+v", stBefore, stAfter)
	}
	rawStatus, err := json.Marshal(stAfter)
	if err != nil {
		t.Fatalf("marshal status: %v", err)
	}
	if strings.Contains(string(rawStatus), bearerCanary) || strings.Contains(string(rawStatus), hintCanary) {
		t.Fatalf("HostStatus leaked supplied canary: %s", rawStatus)
	}

	// Deterministic Serve cancellation closes the Engine and listener cleanly.
	scfg := conversation.DefaultHostConfig()
	scfg.Mode = conversation.ModeServe
	scfg.ListenAddr = "127.0.0.1:0"
	scfg.BearerToken = bearerCanary
	sh, err := conversation.OpenHost(scfg)
	if err != nil {
		t.Fatalf("OpenHost(serve): %v", err)
	}
	sctx, scancel := context.WithCancel(t.Context())
	defer scancel()
	readyCh := make(chan conversation.HostStatus, 1)
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- sh.Serve(sctx, func(st conversation.HostStatus) {
			readyCh <- st
		})
	}()
	var ready conversation.HostStatus
	select {
	case ready = <-readyCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Host.Serve ready")
	}
	hc := &http.Client{Timeout: 5 * time.Second}
	req, _ := http.NewRequestWithContext(sctx, http.MethodGet, "http://"+ready.ListenAddr+"/health", nil)
	req.Header.Set("Authorization", "Bearer "+bearerCanary)
	resp, err := hc.Do(req)
	if err != nil {
		scancel()
		t.Fatalf("auth /health: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	hc.CloseIdleConnections()
	if resp.StatusCode != http.StatusOK || strings.Contains(string(body), bearerCanary) {
		scancel()
		t.Fatalf("auth /health status=%d body=%s", resp.StatusCode, body)
	}
	scancel()
	select {
	case err := <-serveErrCh:
		if err != nil {
			t.Fatalf("Host.Serve cancel exit err=%v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Host.Serve shutdown")
	}
	if !sh.Status().Closed {
		t.Fatalf("expected Host.Status().Closed=true after Serve cancel, got %+v", sh.Status())
	}
}
