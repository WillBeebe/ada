package conversation

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"

	"github.com/WillBeebe/ada-conversation/capture"
	"github.com/WillBeebe/ada-conversation/turn"
)

type normalizedEvent struct {
	Seq      int            `json:"seq"`
	Type     turn.EventType `json:"type"`
	Revision int            `json:"revision"`
	Text     string         `json:"text,omitempty"`
	Code     string         `json:"code,omitempty"`
	Final    bool           `json:"final"`
	IsDraft  bool           `json:"is_draft"`
}

type normalizedOutcome struct {
	Events         []normalizedEvent `json:"events"`
	FinalType      turn.EventType    `json:"final_type,omitempty"`
	FinalText      string            `json:"final_text,omitempty"`
	HistoryLen     int               `json:"history_len"`
	TelDisposition string            `json:"tel_disposition"`
	TelErrorCode   string            `json:"tel_error_code,omitempty"`
}

type blockingCancelLLM struct {
	started chan struct{}
	once    sync.Once
}

func (l *blockingCancelLLM) ModelID() string { return turn.DefaultQwenModelID }

func (l *blockingCancelLLM) Stream(ctx context.Context, req turn.LLMRequest, emit func(string) error) (turn.LLMResult, error) {
	l.once.Do(func() { close(l.started) })
	<-ctx.Done()
	return turn.LLMResult{}, ctx.Err()
}

func normalizeEvents(in []turn.StreamEvent) ([]normalizedEvent, turn.EventType, string) {
	out := make([]normalizedEvent, 0, len(in))
	var finalType turn.EventType
	var phraseText string
	for _, ev := range in {
		out = append(out, normalizedEvent{
			Seq:      ev.Seq,
			Type:     ev.Type,
			Revision: ev.Revision,
			Text:     ev.Text,
			Code:     ev.Code,
			Final:    ev.Final,
			IsDraft:  ev.IsDraft,
		})
		if ev.Type == turn.EventPhrase || ev.Type == turn.EventDelta {
			phraseText += ev.Text
		}
		finalType = ev.Type
	}
	return out, finalType, phraseText
}

func TestReferenceRuntimeVsAdaHostParityAndCancellation(t *testing.T) {
	tag := "v02-parity-turn"
	wav := turn.MakeSyntheticWAV(tag, 420)
	turnID := "00000000-0000-4000-8000-000000000101"

	// 1. Reference runtime (ada-conversation/turn.Engine directly).
	refClk := turn.NewVirtualClock(1_000_000_000)
	refCfg := turn.DefaultEngineConfig()
	refCfg.Clock = refClk
	refCfg.ASR = turn.NewFakeWhisper(refClk)
	refCfg.LLM = turn.NewFakeQwen(refClk)
	refEngine, err := turn.NewEngineChecked(refCfg)
	if err != nil {
		t.Fatalf("ref NewEngineChecked: %v", err)
	}
	defer refEngine.Close()

	refSID, refEpoch, _ := refEngine.NewSession("parity-user")
	refEngine.SetF2Readiness(refSID, true, nil)

	var refEvents []turn.StreamEvent
	refTel, err := refEngine.Ask(t.Context(), turn.AskRequest{
		Version:   turn.ProtocolVersion,
		UserID:    "parity-user",
		SessionID: refSID,
		TurnID:    turnID,
		Source:    "mic",
		WAV:       wav,
		Hint:      tag,
	}, func(ev turn.StreamEvent) error {
		refEvents = append(refEvents, ev)
		return nil
	})
	if err != nil {
		t.Fatalf("ref Ask: %v", err)
	}
	if _, err := refEngine.MarkPresented(turn.PresentedRequest{
		Version:   turn.ProtocolVersion,
		SessionID: refSID,
		TurnID:    turnID,
		Epoch:     refEpoch,
	}); err != nil {
		t.Fatalf("ref MarkPresented: %v", err)
	}
	if _, err := refEngine.Ack(turn.AckRequest{
		Version:    turn.ProtocolVersion,
		SessionID:  refSID,
		TurnID:     turnID,
		Epoch:      refEpoch,
		PlaybackOK: true,
	}); err != nil {
		t.Fatalf("ref Ack: %v", err)
	}
	if err := turn.AuditTurnTelemetry(refTel); err != nil {
		t.Fatalf("ref AuditTurnTelemetry: %v", err)
	}
	refNormEv, refFinal, refText := normalizeEvents(refEvents)
	refOutcome := normalizedOutcome{
		Events:         refNormEv,
		FinalType:      refFinal,
		FinalText:      refText,
		HistoryLen:     len(refEngine.History(refSID)),
		TelDisposition: refTel.Disposition,
		TelErrorCode:   refTel.ErrorCode,
	}

	// 2. Ada local host (in-process Host.AskCollected + MarkPresented + Ack).
	adaClk := turn.NewVirtualClock(1_000_000_000)
	adaCfg := DefaultHostConfig()
	adaCfg.Arm = capture.ArmS0
	adaCfg.Clock = adaClk
	adaCfg.ASR = turn.NewFakeWhisper(adaClk)
	adaCfg.LLM = turn.NewFakeQwen(adaClk)
	adaHost, err := OpenHost(adaCfg)
	if err != nil {
		t.Fatalf("ada OpenHost: %v", err)
	}
	defer adaHost.Close()

	adaSess, err := adaHost.OpenSession("parity-user")
	if err != nil {
		t.Fatalf("ada OpenSession: %v", err)
	}
	adaEvents, adaTel, err := adaHost.AskCollected(t.Context(), turn.AskRequest{
		SessionID: adaSess.SessionID,
		TurnID:    turnID,
		Source:    "mic",
		WAV:       wav,
		Hint:      tag,
	})
	if err != nil {
		t.Fatalf("ada AskCollected: %v", err)
	}
	if _, err := adaHost.MarkPresented(turn.PresentedRequest{
		SessionID: adaSess.SessionID,
		TurnID:    turnID,
		Epoch:     adaSess.Epoch,
	}); err != nil {
		t.Fatalf("ada MarkPresented: %v", err)
	}
	if _, err := adaHost.Ack(turn.AckRequest{
		SessionID:  adaSess.SessionID,
		TurnID:     turnID,
		Epoch:      adaSess.Epoch,
		PlaybackOK: true,
	}); err != nil {
		t.Fatalf("ada Ack: %v", err)
	}
	adaHist, err := adaHost.History()
	if err != nil {
		t.Fatalf("ada History: %v", err)
	}
	if err := turn.AuditTurnTelemetry(adaTel); err != nil {
		t.Fatalf("ada AuditTurnTelemetry: %v", err)
	}
	adaNormEv, adaFinal, adaText := normalizeEvents(adaEvents)
	adaOutcome := normalizedOutcome{
		Events:         adaNormEv,
		FinalType:      adaFinal,
		FinalText:      adaText,
		HistoryLen:     len(adaHist),
		TelDisposition: adaTel.Disposition,
		TelErrorCode:   adaTel.ErrorCode,
	}
	if !reflect.DeepEqual(adaOutcome, refOutcome) {
		t.Fatalf("Ada local Host diverged from reference runtime:\nada=%+v\nref=%+v", adaOutcome, refOutcome)
	}

	// 3. Ada HTTP Handler (authenticated /ask via turn.Server backed by Host Engine).
	httpClk := turn.NewVirtualClock(1_000_000_000)
	httpCfg := DefaultHostConfig()
	httpCfg.BearerToken = "parity-secret-token"
	httpCfg.Clock = httpClk
	httpCfg.ASR = turn.NewFakeWhisper(httpClk)
	httpCfg.LLM = turn.NewFakeQwen(httpClk)
	httpHost, err := OpenHost(httpCfg)
	if err != nil {
		t.Fatalf("http OpenHost: %v", err)
	}
	defer httpHost.Close()

	hnd, err := httpHost.Handler()
	if err != nil {
		t.Fatalf("httpHost.Handler: %v", err)
	}
	ts := httptest.NewServer(hnd)
	defer ts.Close()

	httpSess, err := httpHost.OpenSession("parity-user")
	if err != nil {
		t.Fatalf("http OpenSession: %v", err)
	}
	askBody := askWireBody(t, httpSess.SessionID, turnID, wav, tag)
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+"/ask", bytes.NewReader(askBody))
	req.Header.Set("Authorization", "Bearer "+httpCfg.BearerToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{}).Do(req)
	if err != nil {
		t.Fatalf("HTTP /ask: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("HTTP /ask status=%d want 200", resp.StatusCode)
	}
	var ndBuf bytes.Buffer
	_, _ = ndBuf.ReadFrom(resp.Body)
	httpEvents, err := turn.ParseNDJSON(ndBuf.Bytes())
	if err != nil {
		t.Fatalf("ParseNDJSON: %v", err)
	}
	if _, err := httpHost.MarkPresented(turn.PresentedRequest{TurnID: turnID, Epoch: httpSess.Epoch}); err != nil {
		t.Fatalf("http MarkPresented: %v", err)
	}
	if _, err := httpHost.Ack(turn.AckRequest{TurnID: turnID, Epoch: httpSess.Epoch, PlaybackOK: true}); err != nil {
		t.Fatalf("http Ack: %v", err)
	}
	httpTel, ok := httpHost.LastTelemetry(turnID)
	if !ok {
		t.Fatal("missing HTTP LastTelemetry")
	}
	if err := turn.AuditTurnTelemetry(httpTel, httpCfg.BearerToken); err != nil {
		t.Fatalf("http AuditTurnTelemetry: %v", err)
	}
	httpNormEv, httpFinal, httpText := normalizeEvents(httpEvents)
	httpHist, _ := httpHost.History()
	httpOutcome := normalizedOutcome{
		Events:         httpNormEv,
		FinalType:      httpFinal,
		FinalText:      httpText,
		HistoryLen:     len(httpHist),
		TelDisposition: httpTel.Disposition,
		TelErrorCode:   httpTel.ErrorCode,
	}
	if !reflect.DeepEqual(httpOutcome, refOutcome) {
		t.Fatalf("Ada HTTP Host diverged from reference runtime:\nhttp=%+v\nref=%+v", httpOutcome, refOutcome)
	}

	// 4. Cancellation parity: reference Engine vs Ada Host.
	cancelTag := "v02-cancel-parity"
	cancelWAV := turn.MakeSyntheticWAV(cancelTag, 380)
	cancelTurnID := "00000000-0000-4000-8000-000000000202"

	refCancelLLM := &blockingCancelLLM{started: make(chan struct{})}
	refCCfg := turn.DefaultEngineConfig()
	refCCfg.Clock = turn.NewRealClock()
	refCCfg.ASR = turn.NewFakeWhisper(refCCfg.Clock)
	refCCfg.LLM = refCancelLLM
	refCEng, _ := turn.NewEngineChecked(refCCfg)
	defer refCEng.Close()
	refCSID, _, _ := refCEng.NewSession("cancel-user")
	refCEng.SetF2Readiness(refCSID, true, nil)
	rCtx, rCancel := context.WithCancel(t.Context())
	rResCh := make(chan struct {
		tel turn.TurnTelemetry
		err error
	}, 1)
	go func() {
		tel, err := refCEng.Ask(rCtx, turn.AskRequest{
			Version:   turn.ProtocolVersion,
			SessionID: refCSID,
			TurnID:    cancelTurnID,
			Source:    "mic",
			WAV:       cancelWAV,
			Hint:      cancelTag,
		}, func(turn.StreamEvent) error { return nil })
		rResCh <- struct {
			tel turn.TurnTelemetry
			err error
		}{tel, err}
	}()
	<-refCancelLLM.started
	rCancel()
	rRes := <-rResCh

	adaCancelLLM := &blockingCancelLLM{started: make(chan struct{})}
	adaCCfg := DefaultHostConfig()
	adaCCfg.Clock = turn.NewRealClock()
	adaCCfg.ASR = turn.NewFakeWhisper(adaCCfg.Clock)
	adaCCfg.LLM = adaCancelLLM
	adaCHost, err := OpenHost(adaCCfg)
	if err != nil {
		t.Fatalf("OpenHost(cancel): %v", err)
	}
	defer adaCHost.Close()
	adaCSess, _ := adaCHost.OpenSession("cancel-user")
	aCtx, aCancel := context.WithCancel(t.Context())
	aResCh := make(chan struct {
		tel turn.TurnTelemetry
		err error
	}, 1)
	go func() {
		_, tel, err := adaCHost.AskCollected(aCtx, turn.AskRequest{
			SessionID: adaCSess.SessionID,
			TurnID:    cancelTurnID,
			Source:    "mic",
			WAV:       cancelWAV,
			Hint:      cancelTag,
		})
		aResCh <- struct {
			tel turn.TurnTelemetry
			err error
		}{tel, err}
	}()
	<-adaCancelLLM.started
	aCancel()
	aRes := <-aResCh

	if !errors.Is(rRes.err, context.Canceled) || !errors.Is(aRes.err, context.Canceled) {
		t.Fatalf("cancellation error mismatch: ref=%v ada=%v", rRes.err, aRes.err)
	}
	if len(refCEng.History(refCSID)) != 0 || func() int { h, _ := adaCHost.History(); return len(h) }() != 0 {
		t.Fatal("canceled turn must not commit to session history")
	}
	if rRes.tel.Disposition != aRes.tel.Disposition || rRes.tel.ErrorCode != aRes.tel.ErrorCode {
		t.Fatalf("cancellation telemetry mismatch: ref=(%s,%s) ada=(%s,%s)",
			rRes.tel.Disposition, rRes.tel.ErrorCode, aRes.tel.Disposition, aRes.tel.ErrorCode)
	}
}

func askWireBody(t *testing.T, sid, turnID string, wav []byte, hint string) []byte {
	t.Helper()
	payload := struct {
		Version string `json:"version"`
		Session string `json:"session"`
		ID      string `json:"id"`
		Source  string `json:"source"`
		WAV     string `json:"wav"`
		Hint    string `json:"hint,omitempty"`
	}{
		Version: turn.ProtocolVersion,
		Session: sid,
		ID:      turnID,
		Source:  "mic",
		WAV:     base64.StdEncoding.EncodeToString(wav),
		Hint:    hint,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal /ask payload: %v", err)
	}
	return raw
}
