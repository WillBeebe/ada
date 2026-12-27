// Package tatrix implements Catena Ada's authenticated loopback HTTP bridge
// between Nectere's durable every-job completion feed / managed experiment
// lifecycle APIs and Ada Tatrix's autonomous experiment supervisor.
//
// This adapter deliberately communicates with Nectere strictly over
// authenticated loopback HTTP (127.0.0.1 / localhost / [::1]) without
// importing Nectere's internal packages or adding local replace directives to
// ada/go.mod.
package tatrix

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	// Completion feed source kinds separating product/coding traffic from internal work.
	SourceKindProduct    = "product"
	SourceKindCoding     = "coding"
	SourceKindEval       = "eval"
	SourceKindDoc        = "doc"
	SourceKindTatrixSelf = "tatrix_self"

	// ManagedByTatrix identifies experiments governed by Ada Tatrix standing authorization.
	ManagedByTatrix = "tatrix"

	// Independent rollout lifecycle stages (each requires its own confirmation receipt).
	StageRegistration     = "registration"
	StageOwnershipHandoff = "ownership_handoff"
	StageTrafficRamp      = "traffic_ramp"
	StageBakeGraduation   = "bake_graduation"
	StageCodeFold         = "code_fold"
	StageFlagCleanup      = "flag_cleanup"
	StageInconclusive     = "inconclusive"
	StageRollback         = "rollback"

	// Ownership modes aligned with catena.experiment-profile/v1.
	OwnershipModeObserveOnly     = "observe_only"
	OwnershipModeHandoffPending  = "handoff_pending"
	OwnershipModeManagedTatrix   = "managed_tatrix"
	OwnershipModeNewStagedLaunch = "new_staged_launch"

	// Acquisition modes distinguish newly launched experiments from explicitly handed-off existing studies.
	AcquisitionModeLaunch  = "launch"
	AcquisitionModeHandoff = "handoff"

	// Nectere experiment lifecycle states.
	StateDraft                      = "draft"
	StateRunning                    = "running"
	StatePaused                     = "paused"
	StateBaking                     = "baking"
	StateAwaitingGraduationApproval = "awaiting_graduation_approval"
	StateGraduated                  = "graduated"
	StateRolledBack                 = "rolled_back"
	StateKilled                     = "killed"

	// Outcome classifications reported by Nectere evaluation & management policy.
	OutcomeWin          = "win"
	OutcomeHarm         = "harm"
	OutcomeInconclusive = "inconclusive"

	defaultHTTPTimeout = 15 * time.Second
	maxResponseBytes   = 4 << 20 // 4 MiB
)

var (
	// ErrNonLoopbackURL is returned fail-closed when a non-loopback endpoint is supplied.
	ErrNonLoopbackURL = errors.New("tatrix-adapter: nectere base URL must target a loopback host")
	// ErrMissingToken is returned fail-closed when no authentication token is configured.
	ErrMissingToken = errors.New("tatrix-adapter: authentication token is required")
	// ErrConfigVerificationFailed indicates Nectere's stored experiment/policy config violates Tatrix invariants.
	ErrConfigVerificationFailed = errors.New("tatrix-adapter: stored nectere experiment config failed verification")
	// ErrStagePrerequisiteMissing indicates an out-of-order rollout confirmation (e.g. code_fold before graduation).
	ErrStagePrerequisiteMissing = errors.New("tatrix-adapter: prerequisite rollout stage not confirmed")
)

// APIError captures a non-2xx HTTP response from Nectere.
type APIError struct {
	StatusCode int
	Method     string
	Path       string
	Message    string
}

func (e *APIError) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		return fmt.Sprintf("tatrix-adapter: %s %s returned HTTP %d: %s", e.Method, e.Path, e.StatusCode, e.Message)
	}
	return fmt.Sprintf("tatrix-adapter: %s %s returned HTTP %d", e.Method, e.Path, e.StatusCode)
}

// IsNotFound reports whether err represents an HTTP 404 Not Found from Nectere.
func IsNotFound(err error) bool {
	var ae *APIError
	return errors.As(err, &ae) && ae.StatusCode == http.StatusNotFound
}

// IsConflict reports whether err represents an HTTP 409 Conflict from Nectere.
func IsConflict(err error) bool {
	var ae *APIError
	return errors.As(err, &ae) && ae.StatusCode == http.StatusConflict
}

// ValidateLoopbackURL parses and enforces that rawURL is an http/https URL
// targeting only a loopback address (localhost, 127.0.0.0/8, or ::1) with no
// embedded userinfo.
func ValidateLoopbackURL(rawURL string) (*url.URL, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: empty URL", ErrNonLoopbackURL)
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrNonLoopbackURL, err)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return nil, fmt.Errorf("%w: unsupported scheme %q", ErrNonLoopbackURL, u.Scheme)
	}
	if u.User != nil {
		return nil, fmt.Errorf("%w: embedded URL credentials are forbidden", ErrNonLoopbackURL)
	}
	host := strings.TrimSpace(u.Hostname())
	if host == "" {
		return nil, fmt.Errorf("%w: empty host", ErrNonLoopbackURL)
	}
	if !strings.EqualFold(host, "localhost") {
		addr, parseErr := netip.ParseAddr(host)
		if parseErr != nil || !addr.IsLoopback() {
			return nil, fmt.Errorf("%w: host %q is not loopback", ErrNonLoopbackURL, host)
		}
	}
	u.RawQuery = ""
	u.Fragment = ""
	u.Path = strings.TrimRight(u.Path, "/")
	return u, nil
}

// ClientConfig configures an authenticated loopback HTTP client for Nectere.
type ClientConfig struct {
	BaseURL    string
	Token      string
	HTTPClient *http.Client
	Timeout    time.Duration
}

// Client talks to Nectere's telemetry experiment & completion feed endpoints
// strictly over authenticated loopback HTTP.
type Client struct {
	baseURL string
	token   string
	http    *http.Client
}

// NewClient constructs a validated loopback-only authenticated Nectere client.
func NewClient(cfg ClientConfig) (*Client, error) {
	u, err := ValidateLoopbackURL(cfg.BaseURL)
	if err != nil {
		return nil, err
	}
	token := strings.TrimSpace(cfg.Token)
	if token == "" {
		return nil, ErrMissingToken
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultHTTPTimeout
	}
	var hc *http.Client
	if cfg.HTTPClient != nil {
		cp := *cfg.HTTPClient
		if cp.Timeout <= 0 {
			cp.Timeout = timeout
		}
		origCheck := cp.CheckRedirect
		cp.CheckRedirect = func(req *http.Request, via []*http.Request) error {
			if origCheck != nil {
				if err := origCheck(req, via); err != nil {
					return err
				}
			}
			return errors.New("tatrix-adapter: HTTP redirects are disallowed on loopback bridge")
		}
		hc = &cp
	} else {
		hc = &http.Client{
			Timeout: timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return errors.New("tatrix-adapter: HTTP redirects are disallowed on loopback bridge")
			},
		}
	}
	return &Client{
		baseURL: u.String(),
		token:   token,
		http:    hc,
	}, nil
}

// BaseURL returns the normalized loopback base URL.
func (c *Client) BaseURL() string {
	if c == nil {
		return ""
	}
	return c.baseURL
}

// CompletionEvent mirrors Nectere's structured every-job completion record
// (zero raw user content).
type CompletionEvent struct {
	ArmVector           map[string]string `json:"arm_vector,omitempty"`
	ExperimentIDs       []string          `json:"experiment_ids,omitempty"`
	MissingDataFlags    []string          `json:"missing_data_flags,omitempty"`
	EventID             string            `json:"event_id"`
	JobID               string            `json:"job_id"`
	SwarmID             string            `json:"swarm_id,omitempty"`
	TaskName            string            `json:"task_name,omitempty"`
	SourceKind          string            `json:"source_kind"`
	TerminalStatus      string            `json:"terminal_status"`
	RuntimeRevision     string            `json:"runtime_revision,omitempty"`
	Cohort              string            `json:"cohort,omitempty"`
	PrimaryExperimentID string            `json:"primary_experiment_id,omitempty"`
	PrimaryFlagKey      string            `json:"primary_flag_key,omitempty"`
	PrimaryArm          string            `json:"primary_arm,omitempty"`
	BucketID            string            `json:"bucket_id,omitempty"`
	ModelID             string            `json:"model_id,omitempty"`
	CostTier            string            `json:"cost_tier,omitempty"`
	UnitKey             string            `json:"unit_key,omitempty"`
	TraceDigest         string            `json:"trace_digest,omitempty"`
	Seq                 int64             `json:"seq"`
	RuntimeEpoch        int64             `json:"runtime_epoch"`
	DurationMs          int64             `json:"duration_ms"`
	TotalTokens         int64             `json:"total_tokens"`
	InputTokens         int64             `json:"input_tokens"`
	OutputTokens        int64             `json:"output_tokens"`
	PeakCtxTokens       int64             `json:"peak_ctx_tokens"`
	CompletedAtNs       int64             `json:"completed_at_ns,omitempty"`
	CreatedAtNs         int64             `json:"created_at_ns"`
	CostUSD             float64           `json:"cost_usd"`
	WTUConsumedEst      float64           `json:"wtu_consumed_est"`
	QualityScore        float64           `json:"quality_score"`
	TerminalGen         int               `json:"terminal_gen"`
	ExposurePct         int               `json:"exposure_pct"`
	ReworkCount         int               `json:"rework_count"`
	DissentCount        int               `json:"dissent_count"`
	EscalationCount     int               `json:"escalation_count"`
	ErrorCount          int               `json:"error_count"`
	HasExposure         bool              `json:"has_exposure"`
	Accepted            bool              `json:"accepted"`
	FirstPassAccepted   bool              `json:"first_pass_accepted"`
	CostValid           bool              `json:"cost_valid"`
	WTUValid            bool              `json:"wtu_valid"`
	TelemetryComplete   *bool             `json:"telemetry_complete,omitempty"`
	PlanningEvent       *bool             `json:"planning_event,omitempty"`
}

// CompletionFeedPage mirrors Nectere's ordered completion feed page response.
type CompletionFeedPage struct {
	Events     []CompletionEvent `json:"events"`
	CursorName string            `json:"cursor_name,omitempty"`
	SourceKind string            `json:"source_kind,omitempty"`
	SinceSeq   int64             `json:"since_seq"`
	NextSeq    int64             `json:"next_seq"`
	LatestSeq  int64             `json:"latest_seq"`
	CursorSeq  int64             `json:"cursor_seq"`
	OpenGaps   int               `json:"open_gaps"`
}

// CompletionsQuery parameterizes GET /api/telemetry/experiments/completions.
type CompletionsQuery struct {
	SinceSeq     int64
	Limit        int
	SourceKind   string
	CursorName   string
	ExperimentID string
}

// ExperimentConfig mirrors Nectere's decisions.ExperimentConfig JSON schema.
type ExperimentConfig struct {
	RequireApprovalForGraduate *bool   `json:"require_approval_for_graduate,omitempty"`
	RampSteps                  []int   `json:"ramp_steps,omitempty"`
	CooldownSec                int64   `json:"cooldown_sec,omitempty"`
	BakeHours                  float64 `json:"bake_hours,omitempty"`
	SRMAlpha                   float64 `json:"srm_alpha,omitempty"`
	MSPRTAlpha                 float64 `json:"msprt_alpha,omitempty"`
	MSPRTTau                   float64 `json:"msprt_tau,omitempty"`
	HardAcceptDropPP           float64 `json:"hard_accept_drop_pp,omitempty"`
	HardErrorSpikePP           float64 `json:"hard_error_spike_pp,omitempty"`
	SoftGen1DropPP             float64 `json:"soft_gen1_drop_pp,omitempty"`
	SoftCostIncreasePct        float64 `json:"soft_cost_increase_pct,omitempty"`
	SoftP95DurationIncreasePct float64 `json:"soft_p95_duration_increase_pct,omitempty"`
	MinWinCostSavedPct         float64 `json:"min_win_cost_saved_pct,omitempty"`
	MinWinAcceptLiftPP         float64 `json:"min_win_accept_lift_pp,omitempty"`
	MinWTUValidRatio           float64 `json:"min_wtu_valid_ratio,omitempty"`
	BakeMinTrials              int     `json:"bake_min_trials,omitempty"`
	MinTrialsPerArm            int     `json:"min_trials_per_arm,omitempty"`
}

// ExperimentSpec mirrors Nectere's decisions.ExperimentSpec JSON schema.
type ExperimentSpec struct {
	ID                 string           `json:"experiment_id"`
	FlagKey            string           `json:"flag_key"`
	Layer              string           `json:"layer"`
	LayerMode          string           `json:"layer_mode"`
	Salt               string           `json:"salt,omitempty"`
	State              string           `json:"state"`
	Description        string           `json:"description,omitempty"`
	Owner              string           `json:"owner,omitempty"`
	PrimaryMetric      string           `json:"primary_metric"`
	Config             ExperimentConfig `json:"config"`
	RuntimeEpoch       int64            `json:"runtime_epoch"`
	BakeStartedAtNs    int64            `json:"bake_started_at_ns,omitempty"`
	LastTransitionAtNs int64            `json:"last_transition_at_ns,omitempty"`
	CreatedAtNs        int64            `json:"created_at_ns"`
	UpdatedAtNs        int64            `json:"updated_at_ns"`
	BucketStart        int              `json:"bucket_start"`
	BucketEnd          int              `json:"bucket_end"`
	TreatmentPct       int              `json:"treatment_pct"`
}

// RolloutReceipt mirrors Nectere's per-stage confirmation receipt.
type RolloutReceipt struct {
	Stage         string `json:"stage"`
	Status        string `json:"status"`
	Actor         string `json:"actor,omitempty"`
	Reference     string `json:"reference,omitempty"`
	Notes         string `json:"notes,omitempty"`
	ConfirmedAtNs int64  `json:"confirmed_at_ns"`
	TreatmentPct  int    `json:"treatment_pct,omitempty"`
	RuntimeEpoch  int64  `json:"runtime_epoch,omitempty"`
}

// ManagementPolicy mirrors Nectere's decisions.ExperimentManagementPolicy JSON schema.
type ManagementPolicy struct {
	RolloutStages         map[string]RolloutReceipt `json:"rollout_stages,omitempty"`
	ExperimentID          string                    `json:"experiment_id"`
	ManagedBy             string                    `json:"managed_by,omitempty"`
	Creator               string                    `json:"creator,omitempty"`
	PolicyRev             string                    `json:"policy_rev,omitempty"`
	AllowedSourceKind     string                    `json:"allowed_source_kind,omitempty"`
	RolloutStage          string                    `json:"rollout_stage,omitempty"`
	OutcomeClassification string                    `json:"outcome_classification,omitempty"`
	ExpiryReason          string                    `json:"expiry_reason,omitempty"`
	MaxCostUSD            float64                   `json:"max_cost_usd,omitempty"`
	MaxDurationSec        int64                     `json:"max_duration_sec,omitempty"`
	UpdatedAtNs           int64                     `json:"updated_at_ns"`
	MaxTrials             int                       `json:"max_trials,omitempty"`
	AutoGraduateEnabled   bool                      `json:"auto_graduate_enabled"`
}

// RuntimeEpoch mirrors Nectere's decisions.RuntimeEpoch JSON schema.
type RuntimeEpoch struct {
	RuntimeVersion        string `json:"runtime_version,omitempty"`
	GitSHA                string `json:"git_sha,omitempty"`
	Reason                string `json:"reason,omitempty"`
	GraduatedExperimentID string `json:"graduated_experiment_id,omitempty"`
	Actor                 string `json:"actor,omitempty"`
	Epoch                 int64  `json:"epoch"`
	CreatedAtNs           int64  `json:"created_at_ns"`
}

// ExperimentTransition mirrors Nectere's transition audit row.
type ExperimentTransition struct {
	ID           int64  `json:"id,omitempty"`
	ExperimentID string `json:"experiment_id"`
	Action       string `json:"action"`
	FromState    string `json:"from_state"`
	ToState      string `json:"to_state"`
	FromPct      int    `json:"from_pct"`
	ToPct        int    `json:"to_pct"`
	RuntimeEpoch int64  `json:"runtime_epoch"`
	Actor        string `json:"actor,omitempty"`
	Reason       string `json:"reason,omitempty"`
	CreatedAtNs  int64  `json:"created_at_ns,omitempty"`
}

// ExperimentEvaluation mirrors Nectere's sequential evaluation payload.
type ExperimentEvaluation struct {
	ExperimentID          string   `json:"experiment_id"`
	FlagKey               string   `json:"flag_key"`
	PrimaryMetric         string   `json:"primary_metric"`
	Action                string   `json:"action"`
	Reason                string   `json:"reason"`
	FromState             string   `json:"from_state"`
	ToState               string   `json:"to_state"`
	ManagedBy             string   `json:"managed_by,omitempty"`
	Creator               string   `json:"creator,omitempty"`
	PolicyRev             string   `json:"policy_rev,omitempty"`
	OutcomeClassification string   `json:"outcome_classification,omitempty"`
	ExpiryReason          string   `json:"expiry_reason,omitempty"`
	GuardrailBreaches     []string `json:"guardrail_breaches,omitempty"`
	ExperimentEpoch       int64    `json:"experiment_epoch"`
	CurrentEpoch          int64    `json:"current_epoch"`
	FromPct               int      `json:"from_pct"`
	ToPct                 int      `json:"to_pct"`
	OpenGaps              int      `json:"open_gaps,omitempty"`
	EpochDriftWarning     bool     `json:"epoch_drift_warning"`
}

// ScheduledExperimentEntry mirrors Nectere's decisions.ScheduledExperimentEntry JSON schema.
type ScheduledExperimentEntry struct {
	ExperimentID   string `json:"experiment_id"`
	FlagKey        string `json:"flag_key"`
	Layer          string `json:"layer"`
	LayerMode      string `json:"layer_mode"`
	State          string `json:"state"`
	PrimaryMetric  string `json:"primary_metric"`
	Reason         string `json:"reason"`
	ScheduleSHA256 string `json:"schedule_sha256"`
	Description    string `json:"description"`
	WindowStartSec uint64 `json:"window_start_sec"`
	WindowEndSec   uint64 `json:"window_end_sec"`
	TreatmentPct   int    `json:"treatment_pct"`
	BucketStart    int    `json:"bucket_start"`
	BucketEnd      int    `json:"bucket_end"`
}

// ScheduleResponse matches GET /api/telemetry/experiments/schedule.
type ScheduleResponse struct {
	ScheduleSHA256 string                     `json:"schedule_sha256"`
	NowUTC         string                     `json:"now_utc"`
	Experiments    []ScheduledExperimentEntry `json:"experiments"`
}

// ExperimentUpsertRequest matches Nectere's strict DisallowUnknownFields() POST /api/telemetry/experiments body.
type ExperimentUpsertRequest struct {
	ExperimentID      string            `json:"experiment_id"`
	FlagKey           string            `json:"flag_key"`
	Layer             string            `json:"layer,omitempty"`
	LayerMode         string            `json:"layer_mode,omitempty"`
	Salt              string            `json:"salt,omitempty"`
	State             string            `json:"state,omitempty"`
	Description       string            `json:"description,omitempty"`
	Owner             string            `json:"owner,omitempty"`
	PrimaryMetric     string            `json:"primary_metric,omitempty"`
	ManagedBy         string            `json:"managed_by,omitempty"`
	Creator           string            `json:"creator,omitempty"`
	PolicyRev         string            `json:"policy_rev,omitempty"`
	AllowedSourceKind string            `json:"allowed_source_kind,omitempty"`
	RolloutStage      string            `json:"rollout_stage,omitempty"`
	Config            *ExperimentConfig `json:"config,omitempty"`
	BucketStart       *int              `json:"bucket_start,omitempty"`
	BucketEnd         *int              `json:"bucket_end,omitempty"`
	MaxCostUSD        float64           `json:"max_cost_usd,omitempty"`
	MaxDurationSec    int64             `json:"max_duration_sec,omitempty"`
	MaxTrials         int               `json:"max_trials,omitempty"`
	TreatmentPct      int               `json:"treatment_pct"`
}

// ExperimentUpsertResponse matches POST /api/telemetry/experiments response.
type ExperimentUpsertResponse struct {
	Experiment *ExperimentSpec   `json:"experiment"`
	Policy     *ManagementPolicy `json:"policy,omitempty"`
}

// ExperimentStatusResponse matches GET /api/telemetry/experiments/{id}.
type ExperimentStatusResponse struct {
	Experiment         *ExperimentSpec        `json:"experiment"`
	Evaluation         *ExperimentEvaluation  `json:"evaluation,omitempty"`
	Transitions        []ExperimentTransition `json:"transitions,omitempty"`
	CurrentEpoch       RuntimeEpoch           `json:"current_epoch"`
	OpenGaps           int                    `json:"open_gaps"`
	Policy             *ManagementPolicy      `json:"policy,omitempty"`
	FariScheduleSHA256 string                 `json:"fari_schedule_sha256,omitempty"`
}

// ListExperimentsResponse matches GET /api/telemetry/experiments.
type ListExperimentsResponse struct {
	Experiments  []ExperimentSpec            `json:"experiments"`
	CurrentEpoch RuntimeEpoch                `json:"current_epoch"`
	Policies     map[string]ManagementPolicy `json:"policies,omitempty"`
}

// SetPctRequest matches POST /api/telemetry/experiments/{id}/pct.
type SetPctRequest struct {
	Reason       string `json:"reason,omitempty"`
	Actor        string `json:"actor,omitempty"`
	TreatmentPct *int   `json:"treatment_pct"`
	BucketStart  *int   `json:"bucket_start,omitempty"`
	BucketEnd    *int   `json:"bucket_end,omitempty"`
}

// SetStateRequest matches POST /api/telemetry/experiments/{id}/state.
type SetStateRequest struct {
	State  string `json:"state"`
	Reason string `json:"reason,omitempty"`
	Actor  string `json:"actor,omitempty"`
}

// ExperimentMutationResponse matches POST /{id}/pct and POST /{id}/state.
type ExperimentMutationResponse struct {
	Experiment *ExperimentSpec       `json:"experiment"`
	Transition *ExperimentTransition `json:"transition,omitempty"`
}

// EvaluateRequest matches POST /api/telemetry/experiments/evaluate.
type EvaluateRequest struct {
	ExperimentID string `json:"experiment_id,omitempty"`
	Actor        string `json:"actor,omitempty"`
	Apply        bool   `json:"apply"`
}

// EvaluateItem matches one entry in EvaluateResponse.Results.
type EvaluateItem struct {
	Conflict   string                `json:"conflict,omitempty"`
	Transition *ExperimentTransition `json:"transition,omitempty"`
	Experiment *ExperimentSpec       `json:"experiment,omitempty"`
	Evaluation ExperimentEvaluation  `json:"evaluation"`
	Applied    bool                  `json:"applied"`
}

// EvaluateResponse matches POST /api/telemetry/experiments/evaluate response.
type EvaluateResponse struct {
	DryRun       bool           `json:"dry_run"`
	CurrentEpoch RuntimeEpoch   `json:"current_epoch"`
	Results      []EvaluateItem `json:"results"`
}

// EpochBumpRequest matches POST /api/telemetry/experiments/epochs/bump.
type EpochBumpRequest struct {
	Reason                string `json:"reason"`
	RuntimeVersion        string `json:"runtime_version,omitempty"`
	GitSHA                string `json:"git_sha,omitempty"`
	GraduatedExperimentID string `json:"graduated_experiment_id,omitempty"`
	Actor                 string `json:"actor,omitempty"`
}

// EpochBumpResponse matches POST /api/telemetry/experiments/epochs/bump response.
type EpochBumpResponse struct {
	Epoch RuntimeEpoch `json:"epoch"`
}

// GetCompletions fetches one ordered page from Nectere's durable every-job completion feed.
func (c *Client) GetCompletions(ctx context.Context, q CompletionsQuery) (CompletionFeedPage, error) {
	params := url.Values{}
	if q.SinceSeq >= 0 {
		params.Set("since_seq", strconv.FormatInt(q.SinceSeq, 10))
	}
	if q.Limit > 0 {
		params.Set("limit", strconv.Itoa(q.Limit))
	}
	if sk := strings.TrimSpace(q.SourceKind); sk != "" {
		params.Set("source_kind", sk)
	}
	if cn := strings.TrimSpace(q.CursorName); cn != "" {
		params.Set("cursor", cn)
	}
	if eid := strings.TrimSpace(q.ExperimentID); eid != "" {
		params.Set("experiment_id", eid)
	}
	path := "/api/telemetry/experiments/completions"
	if encoded := params.Encode(); encoded != "" {
		path += "?" + encoded
	}
	var page CompletionFeedPage
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &page); err != nil {
		return CompletionFeedPage{}, err
	}
	return page, nil
}

// UpsertExperiment creates or updates a managed experiment via POST /api/telemetry/experiments.
func (c *Client) UpsertExperiment(ctx context.Context, req ExperimentUpsertRequest) (ExperimentUpsertResponse, error) {
	var resp ExperimentUpsertResponse
	if err := c.doJSON(ctx, http.MethodPost, "/api/telemetry/experiments", req, &resp); err != nil {
		return ExperimentUpsertResponse{}, err
	}
	return resp, nil
}

// GetExperiment fetches full live state, evaluation, transitions, open gaps, and policy for experimentID.
func (c *Client) GetExperiment(ctx context.Context, experimentID string) (ExperimentStatusResponse, error) {
	resp, _, err := c.GetExperimentRaw(ctx, experimentID)
	return resp, err
}

// GetExperimentRaw fetches full live state along with the exact raw JSON bytes
// returned by GET /api/telemetry/experiments/{id} for digest pinning and
// read-only pilot/shadow assessment.
func (c *Client) GetExperimentRaw(ctx context.Context, experimentID string) (ExperimentStatusResponse, []byte, error) {
	id := strings.TrimSpace(experimentID)
	if id == "" {
		return ExperimentStatusResponse{}, nil, errors.New("tatrix-adapter: experiment_id is required")
	}
	path := "/api/telemetry/experiments/" + url.PathEscape(id)
	raw, err := c.doRaw(ctx, http.MethodGet, path, nil)
	if err != nil {
		return ExperimentStatusResponse{}, nil, err
	}
	var resp ExperimentStatusResponse
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &resp); err != nil {
			return ExperimentStatusResponse{}, nil, fmt.Errorf("tatrix-adapter: decode %s %s response: %w", http.MethodGet, path, err)
		}
	}
	return resp, raw, nil
}

// GetExperimentSchedule fetches Nectere's compiled declarative Fari schedule via
// GET /api/telemetry/experiments/schedule (read-only; declarative intent only).
func (c *Client) GetExperimentSchedule(ctx context.Context) (ScheduleResponse, error) {
	var resp ScheduleResponse
	if err := c.doJSON(ctx, http.MethodGet, "/api/telemetry/experiments/schedule", nil, &resp); err != nil {
		return ScheduleResponse{}, err
	}
	return resp, nil
}

// ListExperiments fetches registered experiments and policies from Nectere.
func (c *Client) ListExperiments(ctx context.Context, state, layer, flagKey string) (ListExperimentsResponse, error) {
	params := url.Values{}
	if s := strings.TrimSpace(state); s != "" {
		params.Set("state", s)
	}
	if l := strings.TrimSpace(layer); l != "" {
		params.Set("layer", l)
	}
	if f := strings.TrimSpace(flagKey); f != "" {
		params.Set("flag_key", f)
	}
	path := "/api/telemetry/experiments"
	if encoded := params.Encode(); encoded != "" {
		path += "?" + encoded
	}
	var resp ListExperimentsResponse
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return ListExperimentsResponse{}, err
	}
	return resp, nil
}

// SetExperimentPct adjusts treatment percentage via POST /api/telemetry/experiments/{id}/pct.
func (c *Client) SetExperimentPct(ctx context.Context, experimentID string, req SetPctRequest) (ExperimentMutationResponse, error) {
	id := strings.TrimSpace(experimentID)
	if id == "" {
		return ExperimentMutationResponse{}, errors.New("tatrix-adapter: experiment_id is required")
	}
	var resp ExperimentMutationResponse
	if err := c.doJSON(ctx, http.MethodPost, "/api/telemetry/experiments/"+url.PathEscape(id)+"/pct", req, &resp); err != nil {
		return ExperimentMutationResponse{}, err
	}
	return resp, nil
}

// SetExperimentState updates experiment lifecycle state via POST /api/telemetry/experiments/{id}/state.
func (c *Client) SetExperimentState(ctx context.Context, experimentID string, req SetStateRequest) (ExperimentMutationResponse, error) {
	id := strings.TrimSpace(experimentID)
	if id == "" {
		return ExperimentMutationResponse{}, errors.New("tatrix-adapter: experiment_id is required")
	}
	var resp ExperimentMutationResponse
	if err := c.doJSON(ctx, http.MethodPost, "/api/telemetry/experiments/"+url.PathEscape(id)+"/state", req, &resp); err != nil {
		return ExperimentMutationResponse{}, err
	}
	return resp, nil
}

// EvaluateExperiments invokes scoped Nectere evaluation via POST /api/telemetry/experiments/evaluate.
func (c *Client) EvaluateExperiments(ctx context.Context, req EvaluateRequest) (EvaluateResponse, error) {
	var resp EvaluateResponse
	if err := c.doJSON(ctx, http.MethodPost, "/api/telemetry/experiments/evaluate", req, &resp); err != nil {
		return EvaluateResponse{}, err
	}
	return resp, nil
}

// BumpRuntimeEpoch increments Nectere's runtime epoch via POST /api/telemetry/experiments/epochs/bump.
func (c *Client) BumpRuntimeEpoch(ctx context.Context, req EpochBumpRequest) (EpochBumpResponse, error) {
	var resp EpochBumpResponse
	if err := c.doJSON(ctx, http.MethodPost, "/api/telemetry/experiments/epochs/bump", req, &resp); err != nil {
		return EpochBumpResponse{}, err
	}
	return resp, nil
}

func (c *Client) doRaw(ctx context.Context, method, path string, reqBody any) ([]byte, error) {
	if c == nil {
		return nil, errors.New("tatrix-adapter: nil client")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var bodyReader io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return nil, fmt.Errorf("tatrix-adapter: marshal %s %s: %w", method, path, err)
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("tatrix-adapter: build request %s %s: %w", method, path, err)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("X-Sidecar-Token", c.token)
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("tatrix-adapter: %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("tatrix-adapter: read %s %s response: %w", method, path, err)
	}
	if len(raw) > maxResponseBytes {
		return nil, fmt.Errorf("tatrix-adapter: %s %s response exceeded %d bytes", method, path, maxResponseBytes)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := strings.TrimSpace(string(raw))
		var errObj struct {
			Error   string `json:"error"`
			Message string `json:"message"`
		}
		if json.Unmarshal(raw, &errObj) == nil {
			if errObj.Error != "" {
				msg = errObj.Error
			} else if errObj.Message != "" {
				msg = errObj.Message
			}
		}
		return nil, &APIError{
			StatusCode: resp.StatusCode,
			Method:     method,
			Path:       path,
			Message:    msg,
		}
	}
	return raw, nil
}

func (c *Client) doJSON(ctx context.Context, method, path string, reqBody, dst any) error {
	raw, err := c.doRaw(ctx, method, path, reqBody)
	if err != nil {
		return err
	}
	if dst == nil || len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("tatrix-adapter: decode %s %s response: %w", method, path, err)
	}
	return nil
}
