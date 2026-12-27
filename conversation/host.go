package conversation

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/ada-conversation/capture"
	"github.com/WillBeebe/ada-conversation/controlkit"
	"github.com/WillBeebe/ada-conversation/f2"
	"github.com/WillBeebe/ada-conversation/features"
	"github.com/WillBeebe/ada-conversation/providers"
	"github.com/WillBeebe/ada-conversation/relay"
	"github.com/WillBeebe/ada-conversation/turn"
)

const (
	// DefaultUserID identifies the canonical single local session owner when
	// callers omit an explicit owner user identifier.
	DefaultUserID = "ada-local"

	// DefaultListenAddr is the loopback-only bind target used by Serve mode.
	DefaultListenAddr = "127.0.0.1:0"
)

var (
	ErrHostClosed          = errors.New("ada/conversation: host closed")
	ErrOwnerConflict       = errors.New("ada/conversation: active session owned by another owner")
	ErrSessionNotOpen      = errors.New("ada/conversation: no open local session")
	ErrSessionMismatch     = errors.New("ada/conversation: session ID does not match active single session")
	ErrBearerTokenRequired = errors.New("ada/conversation: bearer token is required when serving HTTP")
	ErrInvalidHostMode     = errors.New("ada/conversation: invalid host mode")
)

// HostMode identifies an explicit Ada local conversation host execution mode.
type HostMode string

const (
	ModeLocal    HostMode = "local"
	ModeServe    HostMode = "serve"
	ModeDryRun   HostMode = "dry-run"
	ModeRollback HostMode = "rollback"
)

// HostConfig configures an explicit Ada-hosted instance of the reusable
// github.com/WillBeebe/ada-conversation engine with single session ownership
// and single provider lifecycle management.
type HostConfig struct {
	Mode        HostMode
	ListenAddr  string
	BearerToken string
	UserID      string

	Arm         capture.Arm
	Speculation bool
	Features    features.Switches
	FeatureIDs  []string

	Model             string
	PromptFingerprint string

	// Live requires real providers (providers.NewLiveASR and providers.NewLiveLLM)
	// and fails closed without falling back to fake providers or custom mocks.
	Live       bool
	ASRConfig  providers.LiveASRConfig
	LLMConfig  providers.LiveLLMConfig
	HTTPClient *http.Client

	// Clock, ASR, and LLM allow injected deterministic single-lifecycle providers
	// strictly when Live == false.
	Clock turn.Clock
	ASR   turn.ASRProvider
	LLM   turn.LLMProvider

	RelayConfig         *relay.Config
	ControlOpts         controlkit.Options
	VerifyControlBundle bool
}

// DefaultHostConfig returns conservative S0 baseline defaults with legacy Ada
// modes untouched and all Wave 1-3 speculative features disabled.
func DefaultHostConfig() HostConfig {
	return HostConfig{
		Mode:              ModeLocal,
		ListenAddr:        DefaultListenAddr,
		UserID:            DefaultUserID,
		Arm:               capture.ArmS0,
		Speculation:       false,
		Features:          features.DefaultSwitches(),
		Model:             turn.DefaultQwenModelID,
		PromptFingerprint: turn.DefaultPromptFingerprint,
	}
}

// DefaultLiveHostConfig returns fail-closed live-provider S0 baseline defaults.
func DefaultLiveHostConfig() HostConfig {
	cfg := DefaultHostConfig()
	cfg.Live = true
	return cfg
}

// FeatureStatus describes active and locked feature switches without exposing secrets.
type FeatureStatus struct {
	ActiveFeatures    []string `json:"active_features"`
	D3Isolated        bool     `json:"d3_isolated"`
	A3EndpointMS      int      `json:"a3_endpoint_ms"`
	E4LearningEnabled bool     `json:"e4_learning_enabled"`
}

// HostStatus is a redacted, JSON-safe snapshot of the hosted engine and owner.
type HostStatus struct {
	Mode                 HostMode      `json:"mode"`
	ContractVersion      string        `json:"contract_version"`
	ProtocolVersion      string        `json:"protocol_version"`
	ListenAddr           string        `json:"listen_addr,omitempty"`
	Live                 bool          `json:"live"`
	ASRModel             string        `json:"asr_model"`
	LLMModel             string        `json:"llm_model"`
	Arm                  capture.Arm   `json:"arm"`
	Speculation          bool          `json:"speculation"`
	Features             FeatureStatus `json:"features"`
	SingleSessionOwner   bool          `json:"single_session_owner"`
	SessionID            string        `json:"session_id,omitempty"`
	OwnerUserID          string        `json:"owner_user_id,omitempty"`
	OwnerEpoch           uint64        `json:"owner_epoch"`
	Serving              bool          `json:"serving"`
	Closed               bool          `json:"closed"`
	ControlStatus        string        `json:"control_status"`
	LegacyModesPreserved bool          `json:"legacy_modes_preserved"`
}

// Host owns one reusable ada-conversation turn.Engine, one ASR/LLM provider
// lifecycle, at most one active local conversation session, and an optional
// loopback HTTP/relay server. Close tears down all owned resources once.
type Host struct {
	mode          HostMode
	bearerToken   string
	defaultUserID string
	live          bool
	controlStatus string
	asrModel      string
	llmModel      string

	engine          *turn.Engine
	server          *turn.Server
	relay           *relay.HTTPRelay
	ownedHTTPClient *http.Client
	relayHTTPClient *http.Client

	mu          sync.Mutex
	listenAddr  string
	sessionID   string
	ownerUserID string
	ownerEpoch  uint64
	lastTurnID  string
	serving     bool
	httpSrv     *http.Server
	listener    net.Listener
	closed      bool

	closeOnce sync.Once
	closeErr  error
}

// OpenHost validates configuration, constructs the single provider lifecycle
// and reusable turn.Engine, and returns a single-owner conversation Host.
func OpenHost(cfg HostConfig) (*Host, error) {
	mode := cfg.Mode
	if mode == "" {
		mode = ModeLocal
	}
	switch mode {
	case ModeLocal, ModeServe, ModeDryRun, ModeRollback:
	default:
		return nil, fmt.Errorf("%w: %q", ErrInvalidHostMode, mode)
	}

	userID := strings.TrimSpace(cfg.UserID)
	if userID == "" {
		userID = DefaultUserID
	}
	listenAddr := strings.TrimSpace(cfg.ListenAddr)
	if listenAddr == "" {
		listenAddr = DefaultListenAddr
	}
	if mode == ModeServe {
		if err := relay.ValidateLoopbackIPv4Addr(listenAddr); err != nil {
			return nil, fmt.Errorf("ada/conversation: serve listen address: %w", err)
		}
		if strings.TrimSpace(cfg.BearerToken) == "" {
			return nil, ErrBearerTokenRequired
		}
	}

	controlStatus := "skipped"
	if cfg.VerifyControlBundle || strings.TrimSpace(cfg.ControlOpts.BundleDir) != "" {
		report, err := controlkit.Verify(cfg.ControlOpts)
		if err != nil {
			return nil, fmt.Errorf("ada/conversation: controlkit verify (%s): %w", report.Status, err)
		}
		controlStatus = report.Status
	}

	// ModeRollback strictly resets all speculative switches and arms to baseline S0.
	engineCfg := turn.DefaultEngineConfig()
	if model := strings.TrimSpace(cfg.Model); model != "" {
		engineCfg.Model = model
	}
	if fp := strings.TrimSpace(cfg.PromptFingerprint); fp != "" {
		engineCfg.PromptFingerprint = fp
	}
	if mode != ModeRollback {
		engineCfg.Features = cfg.Features
		for _, rawID := range cfg.FeatureIDs {
			id := strings.TrimSpace(rawID)
			if id == "" {
				continue
			}
			if err := engineCfg.Features.Set(id, true); err != nil {
				return nil, fmt.Errorf("ada/conversation: feature switch %q: %w", id, err)
			}
		}
		if cfg.Speculation {
			specCfg := turn.SpeculativeEngineConfig(cfg.Arm)
			if !capture.ValidArm(specCfg.Arm) {
				return nil, fmt.Errorf("ada/conversation: invalid capture arm %q", cfg.Arm)
			}
			engineCfg.SpeculationEnabled = true
			engineCfg.Arm = specCfg.Arm
		} else {
			arm := cfg.Arm
			if arm == "" {
				arm = capture.ArmS0
			}
			if arm != capture.ArmS0 {
				return nil, fmt.Errorf("ada/conversation: non-S0 arm %q requires Speculation=true", arm)
			}
			engineCfg.SpeculationEnabled = false
			engineCfg.Arm = capture.ArmS0
		}
	}

	var ownedHTTPClient *http.Client
	var asrProv turn.ASRProvider
	var llmProv turn.LLMProvider

	if cfg.Live {
		if cfg.ASR != nil || cfg.LLM != nil {
			return nil, errors.New("ada/conversation: injected non-live providers are forbidden when Live=true")
		}
		sharedClient := cfg.HTTPClient
		if sharedClient == nil {
			ownedHTTPClient = &http.Client{Timeout: 35 * time.Second}
			sharedClient = ownedHTTPClient
		}
		asrCfg := cfg.ASRConfig
		if asrCfg.HTTPClient == nil {
			asrCfg.HTTPClient = sharedClient
		}
		asr, err := providers.NewLiveASR(asrCfg)
		if err != nil {
			closeOwnedHTTP(ownedHTTPClient)
			return nil, fmt.Errorf("ada/conversation: live ASR required (no fake fallback): %w", err)
		}
		llmCfg := cfg.LLMConfig
		if llmCfg.HTTPClient == nil {
			llmCfg.HTTPClient = sharedClient
		}
		if strings.TrimSpace(llmCfg.ModelID) == "" {
			llmCfg.ModelID = engineCfg.Model
		}
		llm, err := providers.NewLiveLLM(llmCfg)
		if err != nil {
			closeOwnedHTTP(ownedHTTPClient)
			return nil, fmt.Errorf("ada/conversation: live LLM required (no fake fallback): %w", err)
		}
		asrProv = asr
		llmProv = llm
		engineCfg.Clock = turn.NewRealClock()
	} else {
		clk := cfg.Clock
		if clk == nil {
			clk = turn.NewRealClock()
		}
		asrProv = cfg.ASR
		if asrProv == nil {
			asrProv = turn.NewFakeWhisper(clk)
		}
		llmProv = cfg.LLM
		if llmProv == nil {
			llmProv = turn.NewFakeQwen(clk)
		}
		engineCfg.Clock = clk
	}
	engineCfg.ASR = asrProv
	engineCfg.LLM = llmProv

	engine, err := turn.NewEngineChecked(engineCfg)
	if err != nil {
		closeOwnedHTTP(ownedHTTPClient)
		return nil, fmt.Errorf("ada/conversation: init engine: %w", err)
	}

	var relayHandler *relay.HTTPRelay
	var relayClient *http.Client
	if cfg.RelayConfig != nil && strings.TrimSpace(cfg.RelayConfig.UpstreamURL) != "" {
		rc := *cfg.RelayConfig
		if rc.HTTPClient == nil {
			relayClient = &http.Client{Timeout: rc.Timeout}
			rc.HTTPClient = relayClient
		}
		r, err := relay.NewHTTPRelay(rc)
		if err != nil {
			engine.Close()
			closeOwnedHTTP(ownedHTTPClient)
			closeOwnedHTTP(relayClient)
			return nil, fmt.Errorf("ada/conversation: init relay: %w", err)
		}
		relayHandler = r
	}

	return &Host{
		mode:            mode,
		bearerToken:     strings.TrimSpace(cfg.BearerToken),
		defaultUserID:   userID,
		live:            cfg.Live,
		controlStatus:   controlStatus,
		asrModel:        asrProv.ModelID(),
		llmModel:        llmProv.ModelID(),
		engine:          engine,
		server:          turn.NewServer(engine),
		relay:           relayHandler,
		ownedHTTPClient: ownedHTTPClient,
		relayHTTPClient: relayClient,
		listenAddr:      listenAddr,
	}, nil
}

func closeOwnedHTTP(c *http.Client) {
	if c != nil {
		c.CloseIdleConnections()
	}
}

// Engine returns the single reusable ada-conversation Engine owned by this Host.
func (h *Host) Engine() *turn.Engine {
	if h == nil {
		return nil
	}
	return h.engine
}

// Contract returns the frozen ada-conversation contract snapshot.
func Contract() turn.ContractSnapshot {
	return turn.FrozenContract()
}

// OpenSession creates the single active session for userID, failing closed with
// ErrOwnerConflict if any session is already open.
func (h *Host) OpenSession(userID string) (turn.SessionInfo, error) {
	return h.acquireSession(userID, false)
}

// EnsureSession returns the active session if already owned by userID, opens a
// new one if idle, or fails closed with ErrOwnerConflict on foreign owners.
func (h *Host) EnsureSession(userID string) (turn.SessionInfo, error) {
	return h.acquireSession(userID, true)
}

func (h *Host) acquireSession(userID string, reuseSameOwner bool) (turn.SessionInfo, error) {
	if h == nil || h.engine == nil {
		return turn.SessionInfo{}, ErrHostClosed
	}
	uid := strings.TrimSpace(userID)
	if uid == "" {
		uid = h.defaultUserID
	}

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return turn.SessionInfo{}, ErrHostClosed
	}
	if h.sessionID != "" {
		sid := h.sessionID
		owner := h.ownerUserID
		if reuseSameOwner && owner == uid {
			h.mu.Unlock()
			info, ok := h.engine.SessionInfo(sid)
			if !ok {
				return turn.SessionInfo{}, ErrSessionNotOpen
			}
			return info, nil
		}
		h.mu.Unlock()
		return turn.SessionInfo{}, fmt.Errorf("%w: active owner=%q requested=%q", ErrOwnerConflict, owner, uid)
	}
	sid, _, _ := h.engine.NewSession(uid)
	if sid == "" {
		h.mu.Unlock()
		return turn.SessionInfo{}, ErrHostClosed
	}
	// Mark F2 ready for in-process host-controlled turns cleanly.
	h.engine.SetF2Readiness(sid, true, nil)
	h.sessionID = sid
	h.ownerUserID = uid
	h.ownerEpoch++
	h.lastTurnID = ""
	h.mu.Unlock()

	info, ok := h.engine.SessionInfo(sid)
	if !ok {
		return turn.SessionInfo{}, ErrHostClosed
	}
	return info, nil
}

// ReleaseSession closes and clears the single owned active session so a new
// session may be acquired while preserving the single Engine and provider lifecycle.
func (h *Host) ReleaseSession(ctx context.Context) error {
	if h == nil || h.engine == nil {
		return ErrHostClosed
	}
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return ErrHostClosed
	}
	sid := h.sessionID
	h.sessionID = ""
	h.ownerUserID = ""
	h.lastTurnID = ""
	h.mu.Unlock()
	if sid == "" {
		return nil
	}
	_, err := h.engine.Clear(sid)
	return err
}

// SetF2Readiness propagates capture readiness and optional startup trace for the active session.
func (h *Host) SetF2Readiness(ready bool, trace *f2.Trace) error {
	sid, err := h.resolveSessionID("")
	if err != nil {
		return err
	}
	h.engine.SetF2Readiness(sid, ready, trace)
	return nil
}

func (h *Host) resolveSessionID(requested string) (string, error) {
	if h == nil || h.engine == nil {
		return "", ErrHostClosed
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return "", ErrHostClosed
	}
	if h.sessionID == "" {
		return "", ErrSessionNotOpen
	}
	reqID := strings.TrimSpace(requested)
	if reqID == "" || reqID == h.sessionID {
		return h.sessionID, nil
	}
	return "", fmt.Errorf("%w: active=%q got=%q", ErrSessionMismatch, h.sessionID, reqID)
}

func (h *Host) recordTurnID(turnID string) {
	if turnID == "" {
		return
	}
	h.mu.Lock()
	if !h.closed {
		h.lastTurnID = turnID
	}
	h.mu.Unlock()
}

// SessionInfo returns the snapshot for the currently owned session.
func (h *Host) SessionInfo() (turn.SessionInfo, bool) {
	sid, err := h.resolveSessionID("")
	if err != nil {
		return turn.SessionInfo{}, false
	}
	return h.engine.SessionInfo(sid)
}

// Preview submits a speculative preview request bound to the active single session.
func (h *Host) Preview(req turn.PreviewRequest) (turn.PreviewResponse, error) {
	sid, err := h.resolveSessionID(req.SessionID)
	if err != nil {
		return turn.PreviewResponse{}, err
	}
	req.SessionID = sid
	if req.Version == "" {
		req.Version = turn.ProtocolVersion
	}
	return h.engine.Preview(req)
}

// Revoke cancels an active speculative draft bound to the active single session.
func (h *Host) Revoke(req turn.RevokeRequest) error {
	sid, err := h.resolveSessionID(req.SessionID)
	if err != nil {
		return err
	}
	req.SessionID = sid
	if req.Version == "" {
		req.Version = turn.ProtocolVersion
	}
	return h.engine.Revoke(req)
}

// Ask streams a final turn bound to the active single session through emit.
func (h *Host) Ask(ctx context.Context, req turn.AskRequest, emit func(turn.StreamEvent) error) (turn.TurnTelemetry, error) {
	sid, err := h.resolveSessionID(req.SessionID)
	if err != nil {
		return turn.TurnTelemetry{}, err
	}
	req.SessionID = sid
	if req.Version == "" {
		req.Version = turn.ProtocolVersion
	}
	if req.Source == "" {
		req.Source = "mic"
	}
	if emit == nil {
		emit = func(turn.StreamEvent) error { return nil }
	}
	h.recordTurnID(req.TurnID)
	return h.engine.Ask(ctx, req, emit)
}

// AskCollected executes a final turn bound to the active single session and
// returns all emitted StreamEvents alongside TurnTelemetry.
func (h *Host) AskCollected(ctx context.Context, req turn.AskRequest) ([]turn.StreamEvent, turn.TurnTelemetry, error) {
	var events []turn.StreamEvent
	tel, err := h.Ask(ctx, req, func(ev turn.StreamEvent) error {
		events = append(events, ev)
		return nil
	})
	return events, tel, err
}

// AskToSink streams turn events for the active single session into sink.
func (h *Host) AskToSink(ctx context.Context, req turn.AskRequest, sink *turn.RendererSink) (turn.TurnTelemetry, error) {
	sid, err := h.resolveSessionID(req.SessionID)
	if err != nil {
		return turn.TurnTelemetry{}, err
	}
	req.SessionID = sid
	if req.Version == "" {
		req.Version = turn.ProtocolVersion
	}
	if req.Source == "" {
		req.Source = "mic"
	}
	h.recordTurnID(req.TurnID)
	return h.engine.AskToSink(ctx, req, sink)
}

// MarkPresented notifies the owned session that assistant output became visible.
func (h *Host) MarkPresented(req turn.PresentedRequest) (bool, error) {
	sid, err := h.resolveSessionID(req.SessionID)
	if err != nil {
		return false, err
	}
	req.SessionID = sid
	if req.Version == "" {
		req.Version = turn.ProtocolVersion
	}
	return h.engine.MarkPresented(req)
}

// Stop stops the active turn cleanly inside the owned session.
func (h *Host) Stop(req turn.StopRequest) error {
	sid, err := h.resolveSessionID(req.SessionID)
	if err != nil {
		return err
	}
	req.SessionID = sid
	if req.Version == "" {
		req.Version = turn.ProtocolVersion
	}
	return h.engine.Stop(req)
}

// Ack commits client playback completion for the owned session.
func (h *Host) Ack(req turn.AckRequest) (turn.AckResponse, error) {
	sid, err := h.resolveSessionID(req.SessionID)
	if err != nil {
		return turn.AckResponse{}, err
	}
	req.SessionID = sid
	if req.Version == "" {
		req.Version = turn.ProtocolVersion
	}
	return h.engine.Ack(req)
}

// Clear resets the owned session history and active turn while keeping ownership intact.
func (h *Host) Clear() (turn.ClearResponse, error) {
	sid, err := h.resolveSessionID("")
	if err != nil {
		return turn.ClearResponse{}, err
	}
	return h.engine.Clear(sid)
}

// History returns the owned session's acknowledged exchanges.
func (h *Host) History() ([]turn.Exchange, error) {
	sid, err := h.resolveSessionID("")
	if err != nil {
		return nil, err
	}
	return h.engine.History(sid), nil
}

// LastTelemetry returns redacted telemetry for the given (or most recent) turn in the owned session.
func (h *Host) LastTelemetry(turnID string) (turn.TurnTelemetry, bool) {
	sid, err := h.resolveSessionID("")
	if err != nil {
		return turn.TurnTelemetry{}, false
	}
	if turnID == "" {
		h.mu.Lock()
		turnID = h.lastTurnID
		h.mu.Unlock()
	}
	if turnID == "" {
		return turn.TurnTelemetry{}, false
	}
	return h.engine.LastTelemetry(sid, turnID)
}

// RollbackFeature disables one runtime feature switch cleanly.
func (h *Host) RollbackFeature(id string) (features.Switches, error) {
	if h == nil || h.engine == nil {
		return features.Switches{}, ErrHostClosed
	}
	h.mu.Lock()
	closed := h.closed
	h.mu.Unlock()
	if closed {
		return features.Switches{}, ErrHostClosed
	}
	if err := h.engine.RollbackFeature(id); err != nil {
		return features.Switches{}, err
	}
	return h.engine.Features(), nil
}

// RollbackToBaseline resets all Wave 1-3 optional feature switches back to S0.
func (h *Host) RollbackToBaseline() (features.Switches, error) {
	if h == nil || h.engine == nil {
		return features.Switches{}, ErrHostClosed
	}
	h.mu.Lock()
	closed := h.closed
	h.mu.Unlock()
	if closed {
		return features.Switches{}, ErrHostClosed
	}
	h.engine.RollbackAllFeatures()
	return h.engine.Features(), nil
}

// Handler returns the authenticated loopback HTTP handler for the single owned Engine.
func (h *Host) Handler() (http.Handler, error) {
	if h == nil || h.engine == nil {
		return nil, ErrHostClosed
	}
	h.mu.Lock()
	closed := h.closed
	h.mu.Unlock()
	if closed {
		return nil, ErrHostClosed
	}
	if strings.TrimSpace(h.bearerToken) == "" {
		return nil, ErrBearerTokenRequired
	}
	if h.relay != nil {
		return relay.BearerAuthMiddleware(h.bearerToken, h.relay), nil
	}
	return relay.BearerAuthMiddleware(h.bearerToken, h.server), nil
}

// Serve binds a loopback TCP listener, serves the authenticated HTTP handler until
// ctx is canceled or serving fails, and performs ordered Host.Close cleanup.
func (h *Host) Serve(ctx context.Context, onReady func(HostStatus)) error {
	if h == nil || h.engine == nil {
		return ErrHostClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	handler, err := h.Handler()
	if err != nil {
		return err
	}

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return ErrHostClosed
	}
	if h.serving {
		h.mu.Unlock()
		return errors.New("ada/conversation: host already serving")
	}
	addr := h.listenAddr
	if err := relay.ValidateLoopbackIPv4Addr(addr); err != nil {
		h.mu.Unlock()
		return err
	}
	ln, err := net.Listen("tcp4", addr)
	if err != nil {
		h.mu.Unlock()
		return fmt.Errorf("ada/conversation: listen %s: %w", addr, err)
	}
	httpSrv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}
	h.listenAddr = ln.Addr().String()
	h.listener = ln
	h.httpSrv = httpSrv
	h.serving = true
	h.mu.Unlock()

	if onReady != nil {
		onReady(h.Status())
	}

	errCh := make(chan error, 1)
	go func() {
		if serveErr := httpSrv.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- serveErr
		}
		close(errCh)
	}()

	var retErr error
	select {
	case <-ctx.Done():
	case serveErr := <-errCh:
		retErr = serveErr
	}
	if closeErr := h.Close(); retErr == nil && closeErr != nil {
		retErr = closeErr
	}
	return retErr
}

// Status returns a redacted JSON-safe snapshot of the Host configuration and state.
func (h *Host) Status() HostStatus {
	if h == nil || h.engine == nil {
		return HostStatus{
			ContractVersion:      turn.ContractVersion,
			ProtocolVersion:      turn.ProtocolVersion,
			SingleSessionOwner:   true,
			Closed:               true,
			LegacyModesPreserved: true,
		}
	}
	h.mu.Lock()
	addr := h.listenAddr
	sid := h.sessionID
	owner := h.ownerUserID
	epoch := h.ownerEpoch
	serving := h.serving
	closed := h.closed
	h.mu.Unlock()

	cfg := h.engine.Config()
	sw := h.engine.Features()
	active := sw.EnabledIDs()
	slices.Sort(active)

	return HostStatus{
		Mode:            h.mode,
		ContractVersion: turn.ContractVersion,
		ProtocolVersion: turn.ProtocolVersion,
		ListenAddr:      addr,
		Live:            h.live,
		ASRModel:        h.asrModel,
		LLMModel:        h.llmModel,
		Arm:             cfg.Arm,
		Speculation:     cfg.SpeculationEnabled,
		Features: FeatureStatus{
			ActiveFeatures:    active,
			D3Isolated:        true,
			A3EndpointMS:      features.FixedA3EndpointMS,
			E4LearningEnabled: false,
		},
		SingleSessionOwner:   true,
		SessionID:            sid,
		OwnerUserID:          owner,
		OwnerEpoch:           epoch,
		Serving:              serving,
		Closed:               closed,
		ControlStatus:        h.controlStatus,
		LegacyModesPreserved: true,
	}
}

// Close shuts down any HTTP listener gracefully, closes the underlying reusable
// Engine and DraftRegistry, and releases idle HTTP transport connections once.
func (h *Host) Close() error {
	if h == nil {
		return nil
	}
	h.closeOnce.Do(func() {
		h.mu.Lock()
		h.closed = true
		h.serving = false
		httpSrv := h.httpSrv
		ln := h.listener
		h.httpSrv = nil
		h.listener = nil
		h.sessionID = ""
		h.ownerUserID = ""
		h.lastTurnID = ""
		h.mu.Unlock()

		var errs []error
		if httpSrv != nil {
			shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := httpSrv.Shutdown(shutCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errs = append(errs, err)
			}
			cancel()
		} else if ln != nil {
			if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				errs = append(errs, err)
			}
		}
		if h.engine != nil {
			h.engine.Close()
		}
		closeOwnedHTTP(h.ownedHTTPClient)
		closeOwnedHTTP(h.relayHTTPClient)
		if len(errs) > 0 {
			h.closeErr = errors.Join(errs...)
		}
	})
	return h.closeErr
}
