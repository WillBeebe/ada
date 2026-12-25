package delivery

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
)

const defaultClientTimeout = 15 * time.Second

var (
	// ErrInvalidURL indicates a malformed, empty, or unsupported HTTP endpoint URL.
	ErrInvalidURL = errors.New("delivery: invalid endpoint URL")
	// ErrInsecureRemoteURL indicates an unencrypted non-loopback HTTP endpoint or disallowed remote host.
	ErrInsecureRemoteURL = errors.New("delivery: non-loopback http URL requires https")
	// ErrUnauthorized indicates missing or invalid bearer credentials or principal identity.
	ErrUnauthorized = errors.New("delivery: unauthorized")
	// ErrForbidden indicates valid credentials that lack permission for the requested principal or scope.
	ErrForbidden = errors.New("delivery: forbidden")
	// ErrResponseTooLarge indicates an HTTP response body exceeded MaxResponseBytes.
	ErrResponseTooLarge = errors.New("delivery: HTTP response exceeds max bytes")
)

type principalContextKey struct{}

// IsLoopbackHost reports whether host (hostname or host:port, with optional IPv6 brackets)
// refers to a loopback hostname ("localhost", "*.localhost") or loopback IP (127.0.0.0/8, ::1, ::ffff:127.0.0.0/8).
func IsLoopbackHost(host string) bool {
	h := strings.TrimSpace(host)
	if h == "" {
		return false
	}
	if parsedHost, _, err := net.SplitHostPort(h); err == nil {
		h = parsedHost
	}
	h = strings.TrimPrefix(strings.TrimSuffix(h, "]"), "[")
	h = strings.TrimSuffix(h, ".")
	if h == "" {
		return false
	}
	lower := strings.ToLower(h)
	if lower == "localhost" || strings.HasSuffix(lower, ".localhost") {
		return true
	}
	addr, err := netip.ParseAddr(h)
	if err != nil {
		return false
	}
	return addr.Unmap().IsLoopback()
}

// ValidateLoopbackURL parses rawURL and requires an http or https URL targeting a loopback host
// with no embedded userinfo credentials.
func ValidateLoopbackURL(rawURL string) (*url.URL, error) {
	return validateURL(rawURL, true, false)
}

// ValidateTransportURL parses rawURL, rejects embedded userinfo credentials and non-HTTP(S) schemes,
// requires loopback for plain HTTP, and optionally permits remote HTTPS when allowRemoteHTTPS is true.
func ValidateTransportURL(rawURL string, allowRemoteHTTPS bool) (*url.URL, error) {
	return validateURL(rawURL, false, allowRemoteHTTPS)
}

func validateURL(rawURL string, loopbackOnly, allowRemoteHTTPS bool) (*url.URL, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: empty URL", ErrInvalidURL)
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidURL, err)
	}
	if u.User != nil {
		return nil, fmt.Errorf("%w: embedded URL credentials are not allowed", ErrInvalidURL)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return nil, fmt.Errorf("%w: unsupported scheme %q", ErrInvalidURL, u.Scheme)
	}
	hostname := u.Hostname()
	if hostname == "" {
		return nil, fmt.Errorf("%w: missing host", ErrInvalidURL)
	}
	isLoopback := IsLoopbackHost(hostname)
	if loopbackOnly && !isLoopback {
		return nil, fmt.Errorf("%w: host %q is not loopback", ErrInsecureRemoteURL, hostname)
	}
	if scheme == "http" && !isLoopback {
		return nil, fmt.Errorf("%w: http host %q is not loopback", ErrInsecureRemoteURL, hostname)
	}
	if scheme == "https" && !isLoopback && !allowRemoteHTTPS {
		return nil, fmt.Errorf("%w: remote host %q disallowed", ErrInsecureRemoteURL, hostname)
	}
	u.Scheme = scheme
	return u, nil
}

// ParseBearerToken extracts a non-whitespace token from an HTTP Authorization Bearer header.
func ParseBearerToken(authHeader string) (string, bool) {
	trimmed := strings.TrimSpace(authHeader)
	scheme, rest, ok := strings.Cut(trimmed, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	token := strings.TrimSpace(rest)
	if token == "" || strings.ContainsAny(token, " \t\r\n") {
		return "", false
	}
	return token, true
}

// EqualSecret compares two non-empty bearer secrets in constant time.
// Empty secrets always fail closed.
func EqualSecret(actual, expected string) bool {
	if actual == "" || expected == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(actual), []byte(expected)) == 1
}

// ScopeAllowed reports whether target appears in allowed or allowed contains "*".
func ScopeAllowed(allowed []string, target string) bool {
	for _, s := range allowed {
		if s == "*" || s == target {
			return true
		}
	}
	return false
}

// BearerAuthConfig configures server-side constant-time bearer and optional principal/scope checks.
type BearerAuthConfig struct {
	Token             string
	PrincipalHeader   string
	ScopeHeader       string
	AllowedPrincipals map[string][]string
	RequirePrincipal  bool
	AllowAnyPrincipal bool
}

// AuthorizeBearerRequest validates bearer authentication and optional principal/scope headers on r.
// On failure it returns the matching HTTP status code (401 or 403) and a wrapped ErrUnauthorized or ErrForbidden error.
func AuthorizeBearerRequest(r *http.Request, scope string, cfg BearerAuthConfig) (string, int, error) {
	if r == nil {
		return "", http.StatusUnauthorized, fmt.Errorf("%w: nil request", ErrUnauthorized)
	}
	token, ok := ParseBearerToken(r.Header.Get("Authorization"))
	if !ok || !EqualSecret(token, cfg.Token) {
		return "", http.StatusUnauthorized, fmt.Errorf("%w: invalid or missing bearer token", ErrUnauthorized)
	}
	principalHeader := strings.TrimSpace(cfg.PrincipalHeader)
	if principalHeader == "" {
		principalHeader = evnectere.HeaderReviewPrincipal
	}
	principal := strings.TrimSpace(r.Header.Get(principalHeader))
	enforcePrincipal := cfg.RequirePrincipal || len(cfg.AllowedPrincipals) > 0
	if enforcePrincipal {
		if principal == "" {
			return "", http.StatusUnauthorized, fmt.Errorf("%w: missing principal header %s", ErrUnauthorized, principalHeader)
		}
		if len(cfg.AllowedPrincipals) == 0 {
			if !cfg.AllowAnyPrincipal {
				return "", http.StatusForbidden, fmt.Errorf("%w: principal allowlist is empty", ErrForbidden)
			}
		} else {
			allowedScopes, listed := cfg.AllowedPrincipals[principal]
			if !listed {
				return "", http.StatusForbidden, fmt.Errorf("%w: principal %q not allowlisted", ErrForbidden, principal)
			}
			if scope != "" && !ScopeAllowed(allowedScopes, scope) {
				return "", http.StatusForbidden, fmt.Errorf("%w: principal %q lacks scope %q", ErrForbidden, principal, scope)
			}
		}
	}
	if scopeHeader := strings.TrimSpace(cfg.ScopeHeader); scopeHeader != "" && scope != "" {
		if hdrScope := strings.TrimSpace(r.Header.Get(scopeHeader)); hdrScope != "" && hdrScope != scope {
			return "", http.StatusForbidden, fmt.Errorf("%w: scope header %s mismatch", ErrForbidden, scopeHeader)
		}
	}
	return principal, http.StatusOK, nil
}

// ContextWithPrincipal stores an authenticated principal in ctx.
func ContextWithPrincipal(ctx context.Context, principal string) context.Context {
	return context.WithValue(ctx, principalContextKey{}, principal)
}

// PrincipalFromContext retrieves the authenticated principal attached by RequireBearerMiddleware.
func PrincipalFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	p, ok := ctx.Value(principalContextKey{}).(string)
	return p, ok && p != ""
}

// RequireBearerMiddleware enforces AuthorizeBearerRequest before invoking next.
func RequireBearerMiddleware(cfg BearerAuthConfig, scopeFn func(*http.Request) string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r == nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		var scope string
		if scopeFn != nil {
			scope = strings.TrimSpace(scopeFn(r))
		}
		principal, status, err := AuthorizeBearerRequest(r, scope, cfg)
		if err != nil {
			_ = WriteErrorJSON(w, status, err)
			return
		}
		if next == nil {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if principal != "" {
			r = r.WithContext(ContextWithPrincipal(r.Context(), principal))
		}
		next.ServeHTTP(w, r)
	})
}

// LoopbackClientConfig configures a bounded, redirect-refusing HTTP JSON client.
type LoopbackClientConfig struct {
	BaseURL          string
	AllowRemoteHTTPS bool
	BearerToken      string
	Principal        string
	PrincipalHeader  string
	Timeout          time.Duration
	MaxResponseBytes int64
	HTTPClient       *http.Client
}

// LoopbackClient performs authenticated, size-bounded JSON requests against a validated loopback (or remote HTTPS) endpoint.
type LoopbackClient struct {
	baseURL          *url.URL
	bearerToken      string
	principal        string
	principalHeader  string
	maxResponseBytes int64
	httpClient       *http.Client
}

// NewLoopbackClient validates cfg and returns a configured LoopbackClient.
func NewLoopbackClient(cfg LoopbackClientConfig) (*LoopbackClient, error) {
	baseURL, err := ValidateTransportURL(cfg.BaseURL, cfg.AllowRemoteHTTPS)
	if err != nil {
		return nil, err
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultClientTimeout
	}
	maxResp := cfg.MaxResponseBytes
	if maxResp <= 0 {
		maxResp = DefaultMaxPayloadBytes
	}
	principalHeader := strings.TrimSpace(cfg.PrincipalHeader)
	if principalHeader == "" {
		principalHeader = evnectere.HeaderReviewPrincipal
	}
	client := cfg.HTTPClient
	if client == nil {
		transport := http.DefaultTransport
		if dt, ok := transport.(*http.Transport); ok {
			transport = dt.Clone()
		}
		client = &http.Client{
			Timeout:   timeout,
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return errors.New("delivery: HTTP redirects are disabled")
			},
		}
	}
	return &LoopbackClient{
		baseURL:          baseURL,
		bearerToken:      strings.TrimSpace(cfg.BearerToken),
		principal:        strings.TrimSpace(cfg.Principal),
		principalHeader:  principalHeader,
		maxResponseBytes: maxResp,
		httpClient:       client,
	}, nil
}

// DoRaw sends an HTTP request to pathAndQuery with bounded response reading.
func (c *LoopbackClient) DoRaw(ctx context.Context, method, pathAndQuery string, headers map[string]string, body []byte) (int, []byte, error) {
	if c == nil || c.baseURL == nil || c.httpClient == nil {
		return 0, nil, errors.New("delivery: uninitialized LoopbackClient")
	}
	if err := CheckContext(ctx); err != nil {
		return 0, nil, err
	}
	target := *c.baseURL
	pathPart, rawQuery, hasQuery := strings.Cut(pathAndQuery, "?")
	basePath := strings.TrimRight(c.baseURL.Path, "/")
	if pathPart != "" {
		target.Path = basePath + "/" + strings.TrimLeft(pathPart, "/")
	} else {
		target.Path = c.baseURL.Path
	}
	if hasQuery {
		target.RawQuery = rawQuery
	}

	var bodyReader *strings.Reader
	var req *http.Request
	var err error
	if body != nil {
		bodyReader = strings.NewReader(string(body))
		req, err = http.NewRequestWithContext(ctx, method, target.String(), bodyReader)
	} else {
		req, err = http.NewRequestWithContext(ctx, method, target.String(), nil)
	}
	if err != nil {
		return 0, nil, fmt.Errorf("%w: %v", ErrInvalidURL, err)
	}
	if c.bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.bearerToken)
	}
	if c.principal != "" {
		req.Header.Set(c.principalHeader, c.principal)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	for k, v := range headers {
		if strings.TrimSpace(k) != "" {
			req.Header.Set(k, v)
		}
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return 0, nil, fmt.Errorf("%w: %w", ErrContextCanceled, ctxErr)
		}
		return 0, nil, fmt.Errorf("delivery: HTTP transport error: %w", err)
	}
	defer resp.Body.Close()

	raw, err := ReadBoundedBytes(resp.Body, c.maxResponseBytes)
	if err != nil {
		if errors.Is(err, ErrPayloadTooLarge) {
			return resp.StatusCode, nil, fmt.Errorf("%w: %v", ErrResponseTooLarge, err)
		}
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, raw, nil
}

// DoJSON sends a JSON-encoded optional reqBody, classifies non-2xx responses as typed HTTP errors,
// and decodes 2xx responses into respDst using bounded decoding options.
func (c *LoopbackClient) DoJSON(ctx context.Context, method, pathAndQuery string, headers map[string]string, reqBody, respDst any, opts DecodeOptions) (int, []byte, error) {
	var body []byte
	if reqBody != nil {
		var err error
		body, err = EncodeBoundedJSON(reqBody, DefaultMaxPayloadBytes)
		if err != nil {
			return 0, nil, err
		}
	}
	status, raw, err := c.DoRaw(ctx, method, pathAndQuery, headers, body)
	if err != nil {
		return status, raw, err
	}
	if status < http.StatusOK || status >= http.StatusMultipleChoices {
		return status, raw, ClassifyHTTPResponseError(status, raw)
	}
	if respDst != nil {
		decOpts := opts
		if decOpts.MaxBytes <= 0 {
			decOpts.MaxBytes = c.maxResponseBytes
		}
		if err := DecodeBoundedJSONBytes(raw, respDst, decOpts); err != nil {
			return status, raw, err
		}
	}
	return status, raw, nil
}
