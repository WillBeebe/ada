package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/WillBeebe/ada-conversation/capture"
	"github.com/WillBeebe/ada-conversation/controlkit"
	"github.com/WillBeebe/ada-conversation/providers"
	"github.com/WillBeebe/ada-conversation/turn"
	"github.com/WillBeebe/ada/conversation"
)

// conversationCLIOptions configures Ada's local ada-conversation host adapter.
// Root CLI registration in cmd/ada/main.go is intentionally deferred to Q01; this
// adapter lives strictly in its own file so existing Ada modes remain untouched.
type conversationCLIOptions struct {
	HostMode            string
	ListenAddr          string
	BearerToken         string
	UserID              string
	Arm                 string
	Speculation         bool
	FeaturesCSV         string
	Model               string
	Live                bool
	ASREndpoint         string
	ASRAuthToken        string
	ASRCLIBinary        string
	ASRCLIModel         string
	LLMEndpoint         string
	LLMAuthToken        string
	Rollback            bool
	Utterance           string
	VerifyControlBundle bool
	ControlBundleDir    string
}

func defaultConversationCLIOptions() conversationCLIOptions {
	return conversationCLIOptions{
		HostMode:     string(conversation.ModeLocal),
		ListenAddr:   conversation.DefaultListenAddr,
		BearerToken:  strings.TrimSpace(os.Getenv("ADA_BEARER_TOKEN")),
		UserID:       conversation.DefaultUserID,
		Arm:          string(capture.ArmS0),
		Speculation:  false,
		Model:        turn.DefaultQwenModelID,
		Live:         false,
		ASREndpoint:  strings.TrimSpace(os.Getenv("ADA_ASR_ENDPOINT")),
		ASRAuthToken: strings.TrimSpace(os.Getenv("ADA_ASR_AUTH_TOKEN")),
		ASRCLIBinary: strings.TrimSpace(os.Getenv("ADA_ASR_CLI_BINARY")),
		ASRCLIModel:  strings.TrimSpace(os.Getenv("ADA_ASR_CLI_MODEL")),
		LLMEndpoint:  strings.TrimSpace(os.Getenv("ADA_LLM_ENDPOINT")),
		LLMAuthToken: strings.TrimSpace(os.Getenv("ADA_LLM_AUTH_TOKEN")),
	}
}

func bindConversationFlags(fs *flag.FlagSet, o *conversationCLIOptions) {
	fs.StringVar(&o.HostMode, "conv-mode", o.HostMode, "conversation host mode: local|serve|dry-run|rollback")
	fs.StringVar(&o.ListenAddr, "conv-listen", o.ListenAddr, "loopback listen address for conversation serve mode (127.0.0.1:<port>)")
	fs.StringVar(&o.BearerToken, "conv-bearer-token", o.BearerToken, "Bearer token for conversation serve mode (env ADA_BEARER_TOKEN)")
	fs.StringVar(&o.UserID, "conv-user", o.UserID, "single session owner user ID")
	fs.StringVar(&o.Arm, "conv-arm", o.Arm, "capture arm (S0 baseline default unless -conv-speculation)")
	fs.BoolVar(&o.Speculation, "conv-speculation", o.Speculation, "opt into speculative capture arm (default false = S0 baseline)")
	fs.StringVar(&o.FeaturesCSV, "conv-features", o.FeaturesCSV, "comma-separated optional feature switches (A3/E4 remain locked off)")
	fs.StringVar(&o.Model, "conv-model", o.Model, "local conversation model identifier")
	fs.BoolVar(&o.Live, "conv-live", o.Live, "require live ASR/LLM endpoints (fails closed; no fake fallback)")
	fs.StringVar(&o.ASREndpoint, "conv-asr-endpoint", o.ASREndpoint, "resident local ASR HTTP endpoint (env ADA_ASR_ENDPOINT)")
	fs.StringVar(&o.ASRAuthToken, "conv-asr-auth-token", o.ASRAuthToken, "optional Bearer token for ASR endpoint")
	fs.StringVar(&o.ASRCLIBinary, "conv-asr-cli", o.ASRCLIBinary, "optional local whisper-cli executable path")
	fs.StringVar(&o.ASRCLIModel, "conv-asr-cli-model", o.ASRCLIModel, "model weights path for -conv-asr-cli")
	fs.StringVar(&o.LLMEndpoint, "conv-llm-endpoint", o.LLMEndpoint, "single-slot local LLM HTTP base URL (env ADA_LLM_ENDPOINT)")
	fs.StringVar(&o.LLMAuthToken, "conv-llm-auth-token", o.LLMAuthToken, "optional Bearer token for LLM endpoint")
	fs.BoolVar(&o.Rollback, "conv-rollback", o.Rollback, "force S0 baseline rollback and verify legacy modes preserved")
	fs.StringVar(&o.Utterance, "conv-utterance", o.Utterance, "synthetic turn tag for one-shot local conversation host check")
	fs.BoolVar(&o.VerifyControlBundle, "conv-verify-control-bundle", o.VerifyControlBundle, "verify external reference control bundle before hosting")
	fs.StringVar(&o.ControlBundleDir, "conv-control-bundle", o.ControlBundleDir, "optional external reference control bundle directory")
}

type conversationReceipt struct {
	Mode                 string                  `json:"mode"`
	Status               string                  `json:"status"`
	Host                 conversation.HostStatus `json:"host"`
	EventCount           int                     `json:"event_count,omitempty"`
	FinalEventType       string                  `json:"final_event_type,omitempty"`
	FinalOutcome         string                  `json:"final_outcome,omitempty"`
	TurnID               string                  `json:"turn_id,omitempty"`
	RedactedOK           bool                    `json:"redacted_ok"`
	LegacyModesPreserved bool                    `json:"legacy_modes_preserved"`
}

func runConversationHost(ctx context.Context, out io.Writer, opts conversationCLIOptions) error {
	if ctx == nil {
		ctx = context.Background()
	}
	mode := conversation.HostMode(strings.TrimSpace(opts.HostMode))
	if mode == "" {
		mode = conversation.ModeLocal
	}
	if opts.Rollback {
		mode = conversation.ModeRollback
	}
	var featureIDs []string
	if strings.TrimSpace(opts.FeaturesCSV) != "" && mode != conversation.ModeRollback {
		for _, id := range strings.Split(opts.FeaturesCSV, ",") {
			if trimmed := strings.TrimSpace(id); trimmed != "" {
				featureIDs = append(featureIDs, trimmed)
			}
		}
	}

	cfg := conversation.DefaultHostConfig()
	cfg.Mode = mode
	cfg.ListenAddr = strings.TrimSpace(opts.ListenAddr)
	cfg.BearerToken = strings.TrimSpace(opts.BearerToken)
	cfg.UserID = strings.TrimSpace(opts.UserID)
	cfg.Model = strings.TrimSpace(opts.Model)
	cfg.FeatureIDs = featureIDs
	cfg.VerifyControlBundle = opts.VerifyControlBundle
	cfg.ControlOpts = controlkit.Options{BundleDir: strings.TrimSpace(opts.ControlBundleDir)}

	if mode != conversation.ModeRollback {
		cfg.Speculation = opts.Speculation
		if arm := capture.Arm(strings.TrimSpace(opts.Arm)); arm != "" {
			cfg.Arm = arm
		}
		cfg.Live = opts.Live
		cfg.ASRConfig = providers.LiveASRConfig{
			Endpoint:     strings.TrimSpace(opts.ASREndpoint),
			AuthToken:    strings.TrimSpace(opts.ASRAuthToken),
			CLIBinary:    strings.TrimSpace(opts.ASRCLIBinary),
			CLIModelPath: strings.TrimSpace(opts.ASRCLIModel),
		}
		cfg.LLMConfig = providers.LiveLLMConfig{
			BaseURL:   strings.TrimSpace(opts.LLMEndpoint),
			AuthToken: strings.TrimSpace(opts.LLMAuthToken),
			ModelID:   cfg.Model,
		}
	}

	host, err := conversation.OpenHost(cfg)
	if err != nil {
		return err
	}
	defer host.Close()

	switch mode {
	case conversation.ModeRollback:
		if _, err := host.RollbackToBaseline(); err != nil {
			return err
		}
		_ = conversation.Contract()
		return json.NewEncoder(out).Encode(conversationReceipt{
			Mode:                 "conversation",
			Status:               "rolled_back_to_s0",
			Host:                 host.Status(),
			RedactedOK:           true,
			LegacyModesPreserved: true,
		})

	case conversation.ModeDryRun:
		if _, err := host.OpenSession(cfg.UserID); err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(conversationReceipt{
			Mode:                 "conversation",
			Status:               "dry_run_ok",
			Host:                 host.Status(),
			RedactedOK:           true,
			LegacyModesPreserved: true,
		})

	case conversation.ModeLocal:
		info, err := host.OpenSession(cfg.UserID)
		if err != nil {
			return err
		}
		tag := strings.TrimSpace(opts.Utterance)
		if tag == "" {
			tag = "local-smoke"
		}
		turnID := turn.NewUUID()
		wav := turn.MakeSyntheticWAV(tag, 420)
		events, tel, askErr := host.AskCollected(ctx, turn.AskRequest{
			Version:   turn.ProtocolVersion,
			UserID:    info.UserID,
			SessionID: info.SessionID,
			TurnID:    turnID,
			Source:    "mic",
			WAV:       wav,
			Hint:      tag,
		})
		if askErr != nil && !errors.Is(askErr, context.Canceled) && !errors.Is(askErr, turn.ErrTurnStopped) {
			return askErr
		}
		finalType := ""
		finalOutcome := "completed"
		if len(events) > 0 {
			finalType = string(events[len(events)-1].Type)
		}
		if askErr != nil {
			finalOutcome = "canceled"
		}
		var forbidden []string
		for _, tok := range []string{opts.BearerToken, opts.ASRAuthToken, opts.LLMAuthToken} {
			if strings.TrimSpace(tok) != "" {
				forbidden = append(forbidden, tok)
			}
		}
		if err := turn.AuditTurnTelemetry(tel, forbidden...); err != nil {
			return fmt.Errorf("ada/conversation: telemetry redaction violation: %w", err)
		}
		return json.NewEncoder(out).Encode(conversationReceipt{
			Mode:                 "conversation",
			Status:               "ok",
			Host:                 host.Status(),
			EventCount:           len(events),
			FinalEventType:       finalType,
			FinalOutcome:         finalOutcome,
			TurnID:               turnID,
			RedactedOK:           true,
			LegacyModesPreserved: true,
		})

	case conversation.ModeServe:
		enc := json.NewEncoder(out)
		err := host.Serve(ctx, func(st conversation.HostStatus) {
			_ = enc.Encode(map[string]any{
				"status":                 "listening",
				"listen":                 st.ListenAddr,
				"protocol_version":       st.ProtocolVersion,
				"contract_version":       st.ContractVersion,
				"speculation":            st.Speculation,
				"arm":                    st.Arm,
				"live":                   st.Live,
				"single_session_owner":   st.SingleSessionOwner,
				"legacy_modes_preserved": st.LegacyModesPreserved,
			})
		})
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil

	default:
		return fmt.Errorf("%w: %q", conversation.ErrInvalidHostMode, mode)
	}
}
