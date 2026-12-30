// Package loopbacktest provides real authenticated loopback Nectere ReviewHost
// helpers and live contract-suite runners for adapters/nectere and
// adapters/nectere/eventumtest.
package loopbacktest

import (
	"net/http/httptest"
	"testing"

	"github.com/WillBeebe/ada/adapters/internal/adaptertest"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/nectere/v2/turnloopapi"
)

// LoopbackPort owns a live Nectere ReviewHost and authenticated httptest server.
type LoopbackPort struct {
	Host      *turnloopapi.ReviewHost
	Swarm     turnloopapi.LocalSwarm
	SwarmID   string
	Principal string
	Bearer    string
	Server    *httptest.Server
	Client    evnectere.ReviewPort
}

// StartLoopbackPort boots a real temporary Nectere swarm manager + authenticated
// HTTP Watch & Repair Port on loopback and registers cleanup on t.
func StartLoopbackPort(t *testing.T, principal, bearer string) *LoopbackPort {
	t.Helper()
	if principal == "" {
		principal = "ada-contract-adapter"
	}
	if bearer == "" {
		bearer = "ada-contract-bearer"
	}
	host, err := turnloopapi.OpenReviewHost(t.TempDir())
	if err != nil {
		t.Fatalf("loopbacktest: OpenReviewHost failed: %v", err)
	}
	sw, err := host.InitLocalSwarm(t.Context(), "Ada Contract Test", "Differential adapter contract verification")
	if err != nil {
		_ = host.Close()
		t.Fatalf("loopbacktest: InitLocalSwarm failed: %v", err)
	}
	handler, closeSrv, err := host.NewHTTPHandler(bearer, map[string][]string{principal: {sw.SwarmID}})
	if err != nil {
		_ = host.Close()
		t.Fatalf("loopbacktest: NewHTTPHandler failed: %v", err)
	}
	ts := httptest.NewServer(handler)
	t.Cleanup(func() {
		ts.Close()
		closeSrv()
		_ = host.Close()
	})
	client, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
		BaseURL:         ts.URL,
		BearerToken:     bearer,
		CallerPrincipal: principal,
		HTTPClient:      ts.Client(),
	})
	if err != nil {
		t.Fatalf("loopbacktest: NewHTTPReviewClient failed: %v", err)
	}
	caps, err := client.ReviewCapabilities(t.Context())
	if err != nil || !caps.CanObserve() || !caps.CanRepair() {
		t.Fatalf("loopbacktest: ReviewCapabilities = (%+v, %v), want CanObserve && CanRepair", caps, err)
	}
	return &LoopbackPort{
		Host:      host,
		Swarm:     sw,
		SwarmID:   sw.SwarmID,
		Principal: principal,
		Bearer:    bearer,
		Server:    ts,
		Client:    client,
	}
}

// CreateRepairableSlot seeds a real pending witness slot with confirmed terminal
// assignment loss on the loopback ReviewHost.
func (p *LoopbackPort) CreateRepairableSlot(t *testing.T, taskName, deliverable, lossReason string) evnectere.ReviewSlotProjection {
	t.Helper()
	proj, err := p.Host.CreateRepairableSlot(t.Context(), p.SwarmID, taskName, deliverable, lossReason)
	if err != nil {
		t.Fatalf("loopbacktest: CreateRepairableSlot(%q) failed: %v", taskName, err)
	}
	return proj
}

// NewUnauthorizedClient returns an HTTPReviewClient configured with an invalid bearer token.
func (p *LoopbackPort) NewUnauthorizedClient(t *testing.T, badBearer string) evnectere.ReviewPort {
	t.Helper()
	if badBearer == "" || badBearer == p.Bearer {
		badBearer = p.Bearer + "-invalid"
	}
	client, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
		BaseURL:         p.Server.URL,
		BearerToken:     badBearer,
		CallerPrincipal: p.Principal,
		HTTPClient:      p.Server.Client(),
	})
	if err != nil {
		t.Fatalf("loopbacktest: NewHTTPReviewClient(unauth) failed: %v", err)
	}
	return client
}

// Handle adapts p to the provider-neutral adaptertest.LoopbackHandle.
func (p *LoopbackPort) Handle() adaptertest.LoopbackHandle {
	return adaptertest.LoopbackHandle{
		SwarmID:               p.SwarmID,
		Principal:             p.Principal,
		Client:                p.Client,
		CreateRepairableSlot:  p.CreateRepairableSlot,
		NewUnauthorizedClient: p.NewUnauthorizedClient,
	}
}

// StartHandle starts a real LoopbackPort and returns its adaptertest.LoopbackHandle.
func StartHandle(t *testing.T, principal, bearer string) adaptertest.LoopbackHandle {
	t.Helper()
	return StartLoopbackPort(t, principal, bearer).Handle()
}

// RunContractSuite executes all 6 sections of adaptertest's shared differential
// contract suite, wiring the live ObligationHostCrashRecovery section to a real
// loopback ReviewHost.
func RunContractSuite(t *testing.T, target adaptertest.Target) {
	t.Helper()
	adaptertest.RunContractSuite(t, target)
	adaptertest.RunObligationHostCrashRecovery(t, target, StartHandle)
}

// RunObligationHostCrashRecovery executes only the live loopback
// ObligationHostCrashRecovery section (for backends whose 5 store-local sections
// already run in root Ada).
func RunObligationHostCrashRecovery(t *testing.T, target adaptertest.Target) {
	t.Helper()
	adaptertest.RunObligationHostCrashRecovery(t, target, StartHandle)
}
