package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/ada/internal/adacli"
)

func TestConversationCLIAdapterModesAndRollback(t *testing.T) {
	opts := defaultConversationCLIOptions()
	fs := flag.NewFlagSet("ada-conv", flag.ContinueOnError)
	bindConversationFlags(fs, &opts)
	if err := fs.Parse([]string{
		"-conv-mode=local",
		"-conv-utterance=cli-local-turn",
		"-conv-bearer-token=canary-cli-secret-token",
	}); err != nil {
		t.Fatalf("parse flags: %v", err)
	}

	var out bytes.Buffer
	if err := runConversationHost(t.Context(), &out, opts); err != nil {
		t.Fatalf("runConversationHost(local): %v", err)
	}
	if strings.Contains(out.String(), "canary-cli-secret-token") {
		t.Fatalf("receipt leaked bearer token: %s", out.String())
	}
	var rec conversationReceipt
	if err := json.Unmarshal(out.Bytes(), &rec); err != nil {
		t.Fatalf("decode local receipt: %v (%s)", err, out.String())
	}
	if rec.Status != "ok" || rec.FinalEventType != "end" || rec.FinalOutcome != "completed" || !rec.LegacyModesPreserved {
		t.Fatalf("unexpected local receipt: %+v", rec)
	}

	// Rollback mode forces S0 baseline and ignores speculative opt-in flags.
	rbOpts := defaultConversationCLIOptions()
	rbOpts.HostMode = "local"
	rbOpts.Arm = "P300"
	rbOpts.Speculation = true
	rbOpts.FeaturesCSV = "B1"
	rbOpts.Rollback = true
	out.Reset()
	if err := runConversationHost(t.Context(), &out, rbOpts); err != nil {
		t.Fatalf("runConversationHost(rollback): %v", err)
	}
	var rbRec conversationReceipt
	if err := json.Unmarshal(out.Bytes(), &rbRec); err != nil {
		t.Fatalf("decode rollback receipt: %v", err)
	}
	if rbRec.Status != "rolled_back_to_s0" || rbRec.Host.Speculation || rbRec.Host.Arm != "S0" || len(rbRec.Host.Features.ActiveFeatures) != 0 {
		t.Fatalf("rollback receipt did not reset to S0: %+v", rbRec)
	}

	// Live mode with missing endpoints must fail closed.
	liveOpts := defaultConversationCLIOptions()
	liveOpts.HostMode = "dry-run"
	liveOpts.Live = true
	out.Reset()
	if err := runConversationHost(t.Context(), &out, liveOpts); err == nil {
		t.Fatal("expected -conv-live=true with missing endpoints to fail closed")
	}

	// Hook dispatch registration: adacli.Run dispatches "conversation" cleanly.
	out.Reset()
	var errOut bytes.Buffer
	if code := adacli.Run(t.Context(), adacli.Options{
		Args:    []string{"-mode=conversation"},
		Stdout:  &out,
		Stderr:  &errOut,
		Signals: []os.Signal{},
	}, adacli.Hooks{Conversation: Hook()}); code != adacli.ExitOK {
		t.Fatalf("adacli.Run conversation mode failed: code=%d stderr=%q", code, errOut.String())
	}
	var rootRec conversationReceipt
	if err := json.Unmarshal(out.Bytes(), &rootRec); err != nil {
		t.Fatalf("decode conversation receipt: %v (%s)", err, out.String())
	}
	if rootRec.Mode != "conversation" || rootRec.Status != "ok" || !rootRec.LegacyModesPreserved {
		t.Fatalf("unexpected conversation receipt: %+v", rootRec)
	}

	// Existing core demo mode remains untouched when conversation hook is attached.
	out.Reset()
	errOut.Reset()
	if code := adacli.Run(t.Context(), adacli.Options{
		Args:    []string{"-mode=demo", "-receipt=false"},
		Stdout:  &out,
		Stderr:  &errOut,
		Signals: []os.Signal{},
	}, adacli.Hooks{Conversation: Hook()}); code != adacli.ExitOK {
		t.Fatalf("adacli.Run demo mode failed: code=%d stderr=%q", code, errOut.String())
	}
	if strings.TrimSpace(out.String()) == "" {
		t.Fatal("demo mode returned empty output")
	}
}

func TestConversationCLIAdapterServeModeAndCancel(t *testing.T) {
	opts := defaultConversationCLIOptions()
	opts.HostMode = "serve"
	opts.ListenAddr = "127.0.0.1:0"
	opts.BearerToken = "cli-serve-bearer-canary"

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	pr, pw := io.Pipe()
	errCh := make(chan error, 1)
	go func() {
		defer pw.Close()
		errCh <- runConversationHost(ctx, pw, opts)
	}()

	sc := bufio.NewScanner(pr)
	if !sc.Scan() {
		t.Fatalf("expected startup listen line, scan err=%v", sc.Err())
	}
	line := sc.Text()
	var start struct {
		Status          string `json:"status"`
		Listen          string `json:"listen"`
		Arm             string `json:"arm"`
		ContractVersion string `json:"contract_version"`
		SingleOwner     bool   `json:"single_session_owner"`
	}
	if err := json.Unmarshal([]byte(line), &start); err != nil {
		t.Fatalf("parse serve startup JSON %q: %v", line, err)
	}
	if start.Status != "listening" || start.Listen == "" || start.Arm != "S0" || start.ContractVersion != "ada-conversation/v1" || !start.SingleOwner {
		t.Fatalf("unexpected serve startup payload: %+v", start)
	}

	client := &http.Client{Timeout: 5 * time.Second}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+start.Listen+"/health", nil)
	req.Header.Set("Authorization", "Bearer "+opts.BearerToken)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("authenticated /health failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/health status=%d want 200", resp.StatusCode)
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("serve exit error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for serve shutdown")
	}
}
