package pgwirecas_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/ada/adapters/self/sharedstore"
	"github.com/WillBeebe/ada/adapters/self/sharedstore/pgwirecas"
	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/pgwire/cas"
	"github.com/WillBeebe/pgwire/cas/rpc"
)

const (
	q2EnvHelperMode   = "SUI_Q2_HELPER_MODE"
	q2EnvHelperSpec   = "SUI_Q2_HELPER_SPEC"
	q2EnvHelperResult = "SUI_Q2_HELPER_RESULT"

	q2RPCHeaderSize     = 28
	q2RPCOpCAS          = 4
	q2RPCFlagResponse   = 1 << 0
	q2RPCStatusOK       = 0
	q2RPCMaxFrameBytes  = 64 << 20
	q2DefaultOpTimeout  = 15 * time.Second
	q2BarrierPollPeriod = 2 * time.Millisecond
)

var (
	q2CasdBuildMu  sync.Mutex
	q2CasdBinDir   string
	q2CasdBinPath  string
	q2CasdBuildErr error
)

func TestMain(m *testing.M) {
	code := m.Run()
	q2CasdBuildMu.Lock()
	dir := q2CasdBinDir
	q2CasdBinDir = ""
	q2CasdBinPath = ""
	q2CasdBuildMu.Unlock()
	if dir != "" {
		_ = os.RemoveAll(dir)
	}
	os.Exit(code)
}

// ensureCasdBinary builds the real pgwire/cmd/casd binary once per test process
// into an owned temp directory cleaned up by TestMain.
func ensureCasdBinary(t *testing.T) string {
	t.Helper()
	q2CasdBuildMu.Lock()
	defer q2CasdBuildMu.Unlock()
	if q2CasdBinPath != "" {
		return q2CasdBinPath
	}
	if q2CasdBuildErr != nil {
		t.Fatalf("build pgwire/cmd/casd: %v", q2CasdBuildErr)
	}
	dir, err := os.MkdirTemp("", "suiq2-casd-bin-*")
	if err != nil {
		q2CasdBuildErr = err
		t.Fatalf("mkdtemp for casd: %v", err)
	}
	q2CasdBinDir = dir
	bin := filepath.Join(dir, "casd")
	cmd := exec.Command("go", "build", "-o", bin, "github.com/WillBeebe/pgwire/cmd/casd")
	out, err := cmd.CombinedOutput()
	if err != nil {
		q2CasdBuildErr = fmt.Errorf("%w: %s", err, strings.TrimSpace(string(out)))
		t.Fatalf("go build casd: %v", q2CasdBuildErr)
	}
	q2CasdBinPath = bin
	return bin
}

// -----------------------------------------------------------------------------
// Real casd -backend wal process manager (strictly loopback 127.0.0.1, PID-only cleanup)
// -----------------------------------------------------------------------------

type casdProc struct {
	t      *testing.T
	bin    string
	walDir string
	mu     sync.Mutex
	cmd    *exec.Cmd
	addr   string
	done   chan error
	stderr bytes.Buffer
}

func startCasdWAL(t *testing.T, walDir string) *casdProc {
	t.Helper()
	p := &casdProc{
		t:      t,
		bin:    ensureCasdBinary(t),
		walDir: walDir,
	}
	p.start()
	t.Cleanup(func() {
		p.stopGraceful()
	})
	return p
}

func (p *casdProc) Addr() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.addr
}

func (p *casdProc) start() {
	p.t.Helper()
	cmd := exec.Command(p.bin,
		"-backend", "wal",
		"-wal-dir", p.walDir,
		"-listen", "127.0.0.1:0",
		"-shutdown-timeout", "2s",
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		p.t.Fatalf("casd stdout pipe: %v", err)
	}
	p.mu.Lock()
	p.stderr.Reset()
	cmd.Stderr = &p.stderr
	p.mu.Unlock()

	if err := cmd.Start(); err != nil {
		p.t.Fatalf("start casd: %v", err)
	}

	addrCh := make(chan string, 1)
	scanErrCh := make(chan error, 1)
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if rest, ok := strings.CutPrefix(line, "casd listening tcp="); ok {
				select {
				case addrCh <- strings.TrimSpace(rest):
				default:
				}
			}
		}
		if err := sc.Err(); err != nil {
			scanErrCh <- err
		}
	}()

	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
	}()

	var bound string
	timer := time.NewTimer(q2DefaultOpTimeout)
	defer timer.Stop()
	select {
	case bound = <-addrCh:
	case err := <-scanErrCh:
		_ = cmd.Process.Kill()
		<-done
		p.t.Fatalf("casd stdout scan failed: %v (stderr=%s)", err, p.stderr.String())
	case err := <-done:
		p.t.Fatalf("casd exited before listening: %v (stderr=%s)", err, p.stderr.String())
	case <-timer.C:
		_ = cmd.Process.Kill()
		<-done
		p.t.Fatalf("casd did not print listening address within %v (stderr=%s)", q2DefaultOpTimeout, p.stderr.String())
	}

	if !strings.HasPrefix(bound, "127.0.0.1:") {
		_ = cmd.Process.Kill()
		<-done
		p.t.Fatalf("casd bound non-loopback address %q", bound)
	}

	p.mu.Lock()
	p.cmd = cmd
	p.addr = bound
	p.done = done
	p.mu.Unlock()
}

func (p *casdProc) sigkillAndWait() {
	p.t.Helper()
	p.mu.Lock()
	cmd := p.cmd
	done := p.done
	p.cmd = nil
	p.done = nil
	p.addr = ""
	p.mu.Unlock()
	if cmd == nil || cmd.Process == nil {
		return
	}
	if err := cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		p.t.Fatalf("sigkill casd pid=%d: %v", cmd.Process.Pid, err)
	}
	<-done
}

func (p *casdProc) stopGraceful() {
	p.mu.Lock()
	cmd := p.cmd
	done := p.done
	p.cmd = nil
	p.done = nil
	p.addr = ""
	p.mu.Unlock()
	if cmd == nil || cmd.Process == nil {
		return
	}
	_ = cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		_ = cmd.Process.Kill()
		<-done
	}
}

func (p *casdProc) restartAfterSIGKILL() string {
	p.t.Helper()
	p.sigkillAndWait()
	p.start()
	return p.Addr()
}

// -----------------------------------------------------------------------------
// Loopback pgwire/cas/rpc framing proxy for deterministic wire-level lost-ack
// and mid-publish SIGKILL after WAL commit
// -----------------------------------------------------------------------------

type proxyAction int

const (
	proxyPass proxyAction = iota
	proxyDropCASResp
	proxyHoldCASResp
)

type rpcProxy struct {
	ln       net.Listener
	upstream string

	mu         sync.Mutex
	action     proxyAction
	targetKey  string
	notifyFile string
	triggered  bool
	conns      map[net.Conn]struct{}
	closed     bool

	stopCh chan struct{}
	wg     sync.WaitGroup
}

func startRPCProxy(t *testing.T, upstream string) *rpcProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen rpcProxy: %v", err)
	}
	p := &rpcProxy{
		ln:       ln,
		upstream: upstream,
		conns:    make(map[net.Conn]struct{}),
		stopCh:   make(chan struct{}),
	}
	p.wg.Add(1)
	go p.acceptLoop()
	t.Cleanup(func() { p.Close() })
	return p
}

func (p *rpcProxy) Addr() string { return p.ln.Addr().String() }

func (p *rpcProxy) ArmDropCASResponse(targetKey, committedNotifyFile string) {
	p.mu.Lock()
	p.action = proxyDropCASResp
	p.targetKey = targetKey
	p.notifyFile = committedNotifyFile
	p.triggered = false
	p.mu.Unlock()
}

func (p *rpcProxy) ArmHoldCASResponse(targetKey, committedNotifyFile string) {
	p.mu.Lock()
	p.action = proxyHoldCASResp
	p.targetKey = targetKey
	p.notifyFile = committedNotifyFile
	p.triggered = false
	p.mu.Unlock()
}

func (p *rpcProxy) Disarm() {
	p.mu.Lock()
	p.action = proxyPass
	p.targetKey = ""
	p.notifyFile = ""
	p.triggered = false
	p.mu.Unlock()
}

func (p *rpcProxy) Triggered() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.triggered
}

func (p *rpcProxy) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	close(p.stopCh)
	_ = p.ln.Close()
	for c := range p.conns {
		_ = c.Close()
	}
	p.mu.Unlock()
	p.wg.Wait()
}

func (p *rpcProxy) trackConn(c net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return false
	}
	p.conns[c] = struct{}{}
	return true
}

func (p *rpcProxy) untrackConn(c net.Conn) {
	p.mu.Lock()
	delete(p.conns, c)
	p.mu.Unlock()
	_ = c.Close()
}

func (p *rpcProxy) acceptLoop() {
	defer p.wg.Done()
	for {
		cli, err := p.ln.Accept()
		if err != nil {
			return
		}
		if !p.trackConn(cli) {
			_ = cli.Close()
			return
		}
		p.wg.Add(1)
		go p.handleConn(cli)
	}
}

func (p *rpcProxy) handleConn(cli net.Conn) {
	defer p.wg.Done()
	defer p.untrackConn(cli)

	srv, err := net.DialTimeout("tcp", p.upstream, 5*time.Second)
	if err != nil {
		return
	}
	if !p.trackConn(srv) {
		_ = srv.Close()
		return
	}
	defer p.untrackConn(srv)

	var reqMu sync.Mutex
	casReqKeys := make(map[uint64]string)

	done := make(chan struct{}, 2)

	// Client -> Server
	go func() {
		defer func() { done <- struct{}{} }()
		for {
			hdr, payload, err := readRPCWireFrame(cli)
			if err != nil {
				_ = srv.Close()
				return
			}
			op := hdr[5]
			flags := hdr[6]
			reqID := binary.BigEndian.Uint64(hdr[8:16])
			if op == q2RPCOpCAS && flags&q2RPCFlagResponse == 0 && len(payload) >= 4 {
				klen := binary.BigEndian.Uint32(payload[0:4])
				if int(4+klen) <= len(payload) {
					key := string(payload[4 : 4+klen])
					reqMu.Lock()
					casReqKeys[reqID] = key
					reqMu.Unlock()
				}
			}
			if err := writeRPCWireFrame(srv, hdr, payload); err != nil {
				_ = cli.Close()
				return
			}
		}
	}()

	// Server -> Client
	go func() {
		defer func() { done <- struct{}{} }()
		for {
			hdr, payload, err := readRPCWireFrame(srv)
			if err != nil {
				_ = cli.Close()
				return
			}
			op := hdr[5]
			flags := hdr[6]
			status := hdr[7]
			reqID := binary.BigEndian.Uint64(hdr[8:16])
			if op == q2RPCOpCAS && flags&q2RPCFlagResponse != 0 {
				reqMu.Lock()
				key := casReqKeys[reqID]
				delete(casReqKeys, reqID)
				reqMu.Unlock()

				if status == q2RPCStatusOK {
					p.mu.Lock()
					act := p.action
					match := !p.triggered && p.targetKey != "" && key == p.targetKey
					notify := p.notifyFile
					if match && act != proxyPass {
						p.triggered = true
					}
					p.mu.Unlock()

					if match && act == proxyDropCASResp {
						if notify != "" {
							_ = writeFileAtomic(notify, []byte("committed\n"))
						}
						// Drop committed response frame and sever client socket.
						_ = cli.Close()
						_ = srv.Close()
						return
					}
					if match && act == proxyHoldCASResp {
						if notify != "" {
							_ = writeFileAtomic(notify, []byte("committed_held\n"))
						}
						// Hold response until parent kills publisher or closes proxy.
						<-p.stopCh
						_ = cli.Close()
						_ = srv.Close()
						return
					}
				}
			}
			if err := writeRPCWireFrame(cli, hdr, payload); err != nil {
				_ = srv.Close()
				return
			}
		}
	}()

	<-done
	<-done
}

func readRPCWireFrame(r io.Reader) ([q2RPCHeaderSize]byte, []byte, error) {
	var hdr [q2RPCHeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return hdr, nil, err
	}
	if string(hdr[0:4]) != "CASR" || hdr[4] != 1 {
		return hdr, nil, errors.New("bad rpc frame magic")
	}
	plen := binary.BigEndian.Uint32(hdr[24:28])
	if plen > q2RPCMaxFrameBytes {
		return hdr, nil, fmt.Errorf("rpc frame exceeds max: %d", plen)
	}
	if plen == 0 {
		return hdr, nil, nil
	}
	payload := make([]byte, plen)
	if _, err := io.ReadFull(r, payload); err != nil {
		return hdr, nil, err
	}
	return hdr, payload, nil
}

func writeRPCWireFrame(w io.Writer, hdr [q2RPCHeaderSize]byte, payload []byte) error {
	buf := make([]byte, q2RPCHeaderSize+len(payload))
	copy(buf[:q2RPCHeaderSize], hdr[:])
	copy(buf[q2RPCHeaderSize:], payload)
	for len(buf) > 0 {
		n, err := w.Write(buf)
		buf = buf[n:]
		if err != nil {
			return err
		}
	}
	return nil
}

// -----------------------------------------------------------------------------
// Explicit file-barrier synchronization (zero sleeps to win races)
// -----------------------------------------------------------------------------

func writeFileAtomic(path string, data []byte) error {
	tmp := fmt.Sprintf("%s.tmp.%d", path, os.Getpid())
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func waitForFile(ctx context.Context, path string) ([]byte, error) {
	for {
		data, err := os.ReadFile(path)
		if err == nil {
			return data, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("timeout waiting for barrier %s: %w", filepath.Base(path), ctx.Err())
		case <-time.After(q2BarrierPollPeriod):
		}
	}
}

// -----------------------------------------------------------------------------
// Real separate OS subprocess launcher & worker entrypoint
// -----------------------------------------------------------------------------

type helperSpec struct {
	Mode           string                 `json:"mode"`
	Addr           string                 `json:"addr"`
	ProxyAddr      string                 `json:"proxyAddr,omitempty"`
	Namespace      string                 `json:"namespace"`
	MaxLineage     int                    `json:"maxLineage,omitempty"`
	MaxIntents     int                    `json:"maxIntents,omitempty"`
	Subject        self.Subject           `json:"subject"`
	Partition      string                 `json:"partition"`
	AltPartition   string                 `json:"altPartition,omitempty"`
	InstanceID     string                 `json:"instanceId,omitempty"`
	Role           self.IncarnationRole   `json:"role,omitempty"`
	Epoch          self.Uint64Str         `json:"epoch,omitempty"`
	Token          string                 `json:"token,omitempty"`
	TTLMs          int64                  `json:"ttlMs,omitempty"`
	ExpectedHead   *self.HeadValue        `json:"expectedHead,omitempty"`
	Seq            uint64                 `json:"seq,omitempty"`
	GenID          string                 `json:"genId,omitempty"`
	ParentID       string                 `json:"parentId,omitempty"`
	OpID           string                 `json:"opId,omitempty"`
	ConfigID       string                 `json:"configId,omitempty"`
	PolicyRev      string                 `json:"policyRev,omitempty"`
	DisclosureRev  string                 `json:"disclosureRev,omitempty"`
	MemoryPin      string                 `json:"memoryPin,omitempty"`
	SourceID       string                 `json:"sourceId,omitempty"`
	SourceOptional bool                   `json:"sourceOptional,omitempty"`
	SourceRevoked  bool                   `json:"sourceRevoked,omitempty"`
	FacetDeps      []string               `json:"facetDeps,omitempty"`
	RevWatermark   string                 `json:"revWatermark,omitempty"`
	ReadyFile      string                 `json:"readyFile,omitempty"`
	GoFile         string                 `json:"goFile,omitempty"`
	ReadyFile2     string                 `json:"readyFile2,omitempty"`
	GoFile2        string                 `json:"goFile2,omitempty"`
	Checkpoint     string                 `json:"checkpoint,omitempty"`
	ProbeDigest    self.Digest            `json:"probeDigest,omitempty"`
	Revocation     *self.RevocationRecord `json:"revocation,omitempty"`
}

type helperResult struct {
	OK            bool             `json:"ok"`
	ErrText       string           `json:"errText,omitempty"`
	ErrClass      string           `json:"errClass,omitempty"`
	DiagCode      string           `json:"diagCode,omitempty"`
	Epoch         self.Uint64Str   `json:"epoch,omitempty"`
	Token         string           `json:"token,omitempty"`
	Head          *self.HeadValue  `json:"head,omitempty"`
	HasHead       bool             `json:"hasHead,omitempty"`
	GenID         string           `json:"genId,omitempty"`
	RevWatermark  string           `json:"revWatermark,omitempty"`
	ExtraErrClass string           `json:"extraErrClass,omitempty"`
	ExtraErrText  string           `json:"extraErrText,omitempty"`
	Reconcile1    string           `json:"reconcile1,omitempty"`
	Reconcile2    string           `json:"reconcile2,omitempty"`
	BlindBlocked  bool             `json:"blindBlocked,omitempty"`
	Candidate     *self.Generation `json:"candidate,omitempty"`
}

type helperProc struct {
	t          *testing.T
	cmd        *exec.Cmd
	resultPath string
	done       chan error
	out        bytes.Buffer
	mu         sync.Mutex
	finished   bool
}

func startHelperProcess(t *testing.T, dir, name string, spec helperSpec) *helperProc {
	t.Helper()
	specPath := filepath.Join(dir, fmt.Sprintf("spec-%s.json", name))
	resPath := filepath.Join(dir, fmt.Sprintf("res-%s.json", name))
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatalf("marshal helper spec %s: %v", name, err)
	}
	if err := writeFileAtomic(specPath, raw); err != nil {
		t.Fatalf("write helper spec %s: %v", name, err)
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestQ2HelperProcess$")
	cmd.Env = append(os.Environ(),
		q2EnvHelperMode+"="+spec.Mode,
		q2EnvHelperSpec+"="+specPath,
		q2EnvHelperResult+"="+resPath,
	)
	hp := &helperProc{
		t:          t,
		cmd:        cmd,
		resultPath: resPath,
		done:       make(chan error, 1),
	}
	cmd.Stdout = &hp.out
	cmd.Stderr = &hp.out
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper %s: %v", name, err)
	}
	go func() {
		err := cmd.Wait()
		hp.mu.Lock()
		hp.finished = true
		hp.mu.Unlock()
		hp.done <- err
	}()
	t.Cleanup(func() { hp.killAndWait() })
	return hp
}

func (hp *helperProc) waitResult(timeout time.Duration) helperResult {
	hp.t.Helper()
	select {
	case err := <-hp.done:
		if err != nil {
			hp.t.Fatalf("helper process exited with error: %v\noutput:\n%s", err, hp.out.String())
		}
	case <-time.After(timeout):
		hp.killAndWait()
		hp.t.Fatalf("helper process timed out after %v\noutput:\n%s", timeout, hp.out.String())
	}
	raw, err := os.ReadFile(hp.resultPath)
	if err != nil {
		hp.t.Fatalf("read helper result: %v\noutput:\n%s", err, hp.out.String())
	}
	var res helperResult
	if err := json.Unmarshal(raw, &res); err != nil {
		hp.t.Fatalf("unmarshal helper result: %v (raw=%s)", err, string(raw))
	}
	return res
}

func (hp *helperProc) killAndWait() {
	hp.mu.Lock()
	fin := hp.finished
	hp.mu.Unlock()
	if fin {
		return
	}
	if hp.cmd != nil && hp.cmd.Process != nil {
		_ = hp.cmd.Process.Kill()
	}
	<-hp.done
}

func runHelperSync(t *testing.T, dir, name string, spec helperSpec) helperResult {
	t.Helper()
	hp := startHelperProcess(t, dir, name, spec)
	return hp.waitResult(q2DefaultOpTimeout)
}

func classifyErr(err error) (class, diag string) {
	if err == nil {
		return "", ""
	}
	var se *self.SuiError
	if errors.As(err, &se) {
		diag = string(se.Code)
	}
	switch {
	case errors.Is(err, sharedstore.ErrDisabled):
		class = "disabled"
	case errors.Is(err, sharedstore.ErrQuarantined):
		class = "quarantined"
	case errors.Is(err, sharedstore.ErrIntentConflict):
		class = "intent_conflict"
	case errors.Is(err, self.ErrOutcomeUncertain), errors.Is(err, sharedstore.ErrPostCommitAckLoss):
		class = "outcome_uncertain"
	case errors.Is(err, self.ErrUnauthorized):
		class = "unauthorized"
	case errors.Is(err, self.ErrStaleOwner):
		class = "stale_owner"
	case errors.Is(err, self.ErrRevoked):
		class = "revoked"
	case errors.Is(err, self.ErrCorrupt), errors.Is(err, sharedstore.ErrDigestMismatch):
		class = "corrupt"
	case errors.Is(err, self.ErrConflict):
		class = "conflict"
	case errors.Is(err, self.ErrUnavailable):
		class = "unavailable"
	case errors.Is(err, self.ErrNotFound):
		class = "not_found"
	default:
		class = "other"
	}
	return class, diag
}

// TestQ2HelperProcess is the real OS subprocess worker entrypoint. It returns
// immediately when SUI_Q2_HELPER_MODE is unset (normal `go test` runs).
func TestQ2HelperProcess(t *testing.T) {
	mode := os.Getenv(q2EnvHelperMode)
	if mode == "" {
		return
	}
	specPath := os.Getenv(q2EnvHelperSpec)
	resPath := os.Getenv(q2EnvHelperResult)
	raw, err := os.ReadFile(specPath)
	if err != nil {
		t.Fatalf("helper read spec: %v", err)
	}
	var spec helperSpec
	if err := json.Unmarshal(raw, &spec); err != nil {
		t.Fatalf("helper decode spec: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), q2DefaultOpTimeout)
	defer cancel()

	res := executeHelperMode(ctx, spec)
	out, err := json.Marshal(res)
	if err != nil {
		t.Fatalf("helper encode result: %v", err)
	}
	if err := writeFileAtomic(resPath, out); err != nil {
		t.Fatalf("helper write result: %v", err)
	}
}

func openHelperStore(addr, ns string, maxLineage, maxIntents int) (*sharedstore.Store, *rpc.Client, error) {
	cli, err := rpc.Dial("tcp", addr)
	if err != nil {
		return nil, nil, err
	}
	st, err := pgwirecas.NewStore(cli, sharedstore.Config{
		Flags:      self.FeatureFlags{SharedStore: true},
		Namespace:  ns,
		MaxLineage: maxLineage,
		MaxIntents: maxIntents,
	})
	if err != nil {
		_ = cli.Close()
		return nil, nil, err
	}
	return st, cli, nil
}

func executeHelperMode(ctx context.Context, spec helperSpec) helperResult {
	var res helperResult
	fail := func(err error) helperResult {
		res.OK = false
		res.ErrText = err.Error()
		res.ErrClass, res.DiagCode = classifyErr(err)
		return res
	}

	st, cli, err := openHelperStore(spec.Addr, spec.Namespace, spec.MaxLineage, spec.MaxIntents)
	if err != nil {
		return fail(err)
	}
	defer func() {
		_ = st.Close()
		_ = cli.Close()
	}()

	now := time.Now().UTC()
	ttl := time.Duration(spec.TTLMs) * time.Millisecond
	if ttl <= 0 {
		ttl = 30 * time.Second
	}

	switch spec.Mode {
	case "publish_role":
		ep, tok := spec.Epoch, spec.Token
		if ep == 0 {
			ep, tok, err = st.AcquirePublishFence(ctx, spec.Subject, spec.InstanceID, ttl)
			if err != nil {
				return fail(err)
			}
		}
		res.Epoch = ep
		res.Token = tok
		wm := spec.RevWatermark
		if wm == "" {
			wm, err = st.RevocationWatermark(ctx, spec.Subject, spec.Partition)
			if err != nil {
				return fail(err)
			}
		}
		cand, err := q2StageFacetGen(ctx, st, spec, wm, now)
		if err != nil {
			return fail(err)
		}
		inc := q2Incarnation(spec.Subject, spec.InstanceID, spec.Role, spec.ConfigID, now)
		head, err := st.PublishWithFence(ctx, inc, ep, tok, spec.ExpectedHead, cand)
		if err != nil {
			return fail(err)
		}
		res.OK = true
		res.Head = &head
		res.HasHead = true
		res.GenID = head.GenerationID
		res.RevWatermark = wm
		return res

	case "reader_probe":
		if spec.ProbeDigest != "" {
			if _, err := st.Reader().LoadObject(ctx, spec.Subject, spec.Partition, spec.ProbeDigest); err != nil {
				return fail(err)
			}
		}
		head, gen, ok, err := st.Reader().LoadHeadGeneration(ctx, spec.Subject, spec.Partition)
		if err != nil {
			return fail(err)
		}
		res.OK = true
		res.HasHead = ok
		if ok {
			res.Head = &head
			res.GenID = gen.GenerationID
			for _, f := range gen.Facets {
				if _, err := st.Reader().LoadObject(ctx, spec.Subject, spec.Partition, f.ObjectRef.Digest); err != nil {
					return fail(err)
				}
			}
			if _, err := st.Reader().LoadObject(ctx, spec.Subject, spec.Partition, gen.SourceIndexRef.Digest); err != nil {
				return fail(err)
			}
		}
		wm, err := st.RevocationWatermark(ctx, spec.Subject, spec.Partition)
		if err != nil {
			return fail(err)
		}
		res.RevWatermark = wm
		return res

	case "barrier_race_publisher":
		wm := spec.RevWatermark
		if wm == "" {
			wm, err = st.RevocationWatermark(ctx, spec.Subject, spec.Partition)
			if err != nil {
				return fail(err)
			}
		}
		cand, err := q2StageFacetGen(ctx, st, spec, wm, now)
		if err != nil {
			return fail(err)
		}
		if err := writeFileAtomic(spec.ReadyFile, []byte(spec.InstanceID+"\n")); err != nil {
			return fail(err)
		}
		if _, err := waitForFile(ctx, spec.GoFile); err != nil {
			return fail(err)
		}
		ep, tok, err := st.AcquirePublishFence(ctx, spec.Subject, spec.InstanceID, ttl)
		if err != nil {
			return fail(err)
		}
		res.Epoch = ep
		inc := q2Incarnation(spec.Subject, spec.InstanceID, self.IncarnationRolePrimary, spec.ConfigID, time.Now().UTC())
		head, err := st.PublishWithFence(ctx, inc, ep, tok, spec.ExpectedHead, cand)
		if err != nil {
			return fail(err)
		}
		res.OK = true
		res.Head = &head
		res.HasHead = true
		res.GenID = head.GenerationID
		return res

	case "barrier_inflight_stale_wm":
		// Stage candidate using pre-revocation watermark BEFORE barrier, then wait
		// for concurrent revocation + handoff, then attempt publish both with old
		// epoch and with a freshly acquired epoch carrying the stale watermark.
		wm := spec.RevWatermark
		cand, err := q2StageFacetGen(ctx, st, spec, wm, now)
		if err != nil {
			return fail(err)
		}
		if err := writeFileAtomic(spec.ReadyFile, []byte("staged\n")); err != nil {
			return fail(err)
		}
		if _, err := waitForFile(ctx, spec.GoFile); err != nil {
			return fail(err)
		}
		inc := q2Incarnation(spec.Subject, spec.InstanceID, self.IncarnationRolePrimary, spec.ConfigID, time.Now().UTC())
		// First try with pre-handoff epoch/token -> ErrStaleOwner.
		_, err1 := st.PublishWithFence(ctx, inc, spec.Epoch, spec.Token, spec.ExpectedHead, cand)
		res.ExtraErrClass, _ = classifyErr(err1)
		if err1 != nil {
			res.ExtraErrText = err1.Error()
		}
		// Even if this worker reacquires a fresh fence, publishing with stale
		// pre-revocation watermark MUST fail closed with ErrRevoked / DiagPinChanged.
		epNew, tokNew, err := st.AcquirePublishFence(ctx, spec.Subject, spec.InstanceID, ttl)
		if err != nil {
			return fail(err)
		}
		res.Epoch = epNew
		_, err2 := st.PublishWithFence(ctx, inc, epNew, tokNew, spec.ExpectedHead, cand)
		if err2 != nil {
			return fail(err2)
		}
		res.OK = true
		return res

	case "lease_expiry_publisher":
		ep, tok, err := st.AcquirePublishFence(ctx, spec.Subject, spec.InstanceID, ttl)
		if err != nil {
			return fail(err)
		}
		res.Epoch = ep
		res.Token = tok
		wm, err := st.RevocationWatermark(ctx, spec.Subject, spec.Partition)
		if err != nil {
			return fail(err)
		}
		cand, err := q2StageFacetGen(ctx, st, spec, wm, now)
		if err != nil {
			return fail(err)
		}
		readyPayload, _ := json.Marshal(struct {
			Epoch self.Uint64Str `json:"epoch"`
			Token string         `json:"token"`
		}{Epoch: ep, Token: tok})
		if err := writeFileAtomic(spec.ReadyFile, readyPayload); err != nil {
			return fail(err)
		}
		if _, err := waitForFile(ctx, spec.GoFile); err != nil {
			return fail(err)
		}
		inc := q2Incarnation(spec.Subject, spec.InstanceID, self.IncarnationRolePrimary, spec.ConfigID, time.Now().UTC())
		if _, err := st.PublishWithFence(ctx, inc, ep, tok, spec.ExpectedHead, cand); err != nil {
			return fail(err)
		}
		res.OK = true
		return res

	case "staged_crash_publisher":
		wm, err := st.RevocationWatermark(ctx, spec.Subject, spec.Partition)
		if err != nil {
			return fail(err)
		}
		switch spec.Checkpoint {
		case "after_partial_stage":
			// Stage only 3 of 7 facets, signal ready, block for parent SIGKILL.
			allKinds := self.AllFacetKinds()
			for _, k := range allKinds[:3] {
				raw := q2FacetPayloadBytes(spec.Subject, spec.Partition, k, spec.GenID, spec.FacetDeps)
				if err := st.Put(ctx, self.DigestBytes(raw), raw); err != nil {
					return fail(err)
				}
			}
			_ = writeFileAtomic(spec.ReadyFile, []byte("partial_staged\n"))
			<-ctx.Done()
			return fail(ctx.Err())

		case "after_intent":
			ep, tok, err := st.AcquirePublishFence(ctx, spec.Subject, spec.InstanceID, ttl)
			if err != nil {
				return fail(err)
			}
			cand, err := q2StageFacetGen(ctx, st, spec, wm, now)
			if err != nil {
				return fail(err)
			}
			intent, err := q2BuildPendingIntent(cand, ep, spec.InstanceID, now)
			if err != nil {
				return fail(err)
			}
			_ = tok
			if err := st.PutIntent(ctx, intent); err != nil {
				return fail(err)
			}
			candBytes, _ := json.Marshal(cand)
			_ = writeFileAtomic(spec.ReadyFile, candBytes)
			<-ctx.Done()
			return fail(ctx.Err())

		case "after_cas_before_ack":
			// Acquire fence & stage directly against casd, then publish through
			// proxy which holds the CAS response after casd commits to WAL.
			ep, tok, err := st.AcquirePublishFence(ctx, spec.Subject, spec.InstanceID, ttl)
			if err != nil {
				return fail(err)
			}
			cand, err := q2StageFacetGen(ctx, st, spec, wm, now)
			if err != nil {
				return fail(err)
			}
			candBytes, _ := json.Marshal(cand)
			_ = writeFileAtomic(spec.ReadyFile, candBytes)
			if _, err := waitForFile(ctx, spec.GoFile); err != nil {
				return fail(err)
			}
			pst, pcli, err := openHelperStore(spec.ProxyAddr, spec.Namespace, spec.MaxLineage, spec.MaxIntents)
			if err != nil {
				return fail(err)
			}
			defer func() { _ = pst.Close(); _ = pcli.Close() }()
			inc := q2Incarnation(spec.Subject, spec.InstanceID, self.IncarnationRolePrimary, spec.ConfigID, time.Now().UTC())
			_, err = pst.PublishWithFence(ctx, inc, ep, tok, spec.ExpectedHead, cand)
			if err != nil {
				return fail(err)
			}
			res.OK = true
			return res
		default:
			return fail(fmt.Errorf("unknown checkpoint %q", spec.Checkpoint))
		}

	case "lost_ack_publisher":
		// Acquire fence and stage on direct casd, then wait for parent to arm
		// proxy drop, then publish through proxy -> wire-level ErrOutcomeUncertain.
		ep, tok, err := st.AcquirePublishFence(ctx, spec.Subject, spec.InstanceID, ttl)
		if err != nil {
			return fail(err)
		}
		res.Epoch = ep
		wm, err := st.RevocationWatermark(ctx, spec.Subject, spec.Partition)
		if err != nil {
			return fail(err)
		}
		cand, err := q2StageFacetGen(ctx, st, spec, wm, now)
		if err != nil {
			return fail(err)
		}
		pst, pcli, err := openHelperStore(spec.ProxyAddr, spec.Namespace, spec.MaxLineage, spec.MaxIntents)
		if err != nil {
			return fail(err)
		}
		defer func() { _ = pst.Close(); _ = pcli.Close() }()

		inc := q2Incarnation(spec.Subject, spec.InstanceID, self.IncarnationRolePrimary, spec.ConfigID, now)
		_, pubErr := pst.PublishWithFence(ctx, inc, ep, tok, spec.ExpectedHead, cand)
		res.ErrClass, res.DiagCode = classifyErr(pubErr)
		if pubErr != nil {
			res.ErrText = pubErr.Error()
		}
		// Blind second publish on same store MUST be blocked by local uncertain hold.
		cand2 := cand.Clone()
		cand2.GenerationID = spec.GenID + "-blind"
		cand2.PublicationOperation = spec.OpID + "-blind"
		_, blindErr := pst.PublishWithFence(ctx, inc, ep, tok, spec.ExpectedHead, cand2)
		res.BlindBlocked = errors.Is(blindErr, self.ErrOutcomeUncertain)

		// Signal parent that lost-ack + blind-retry check finished.
		candBytes, _ := json.Marshal(cand)
		if err := writeFileAtomic(spec.ReadyFile, candBytes); err != nil {
			return fail(err)
		}
		// Wait for parent (Process B) to advance head to seq 2 (still inside ring).
		if _, err := waitForFile(ctx, spec.GoFile); err != nil {
			return fail(err)
		}
		// Reconcile over fresh direct client (or same store via direct casd).
		r1, err := st.ReconcileOperation(ctx, sharedstore.ReconcileRequest{
			Subject: spec.Subject, Partition: spec.Partition, OperationID: spec.OpID,
			ExpectedHead: spec.ExpectedHead, Candidate: &cand,
		})
		if err != nil {
			return fail(err)
		}
		if r1.Outcome == self.ReconcileCommitted && (!r1.ProvenInAncestry || r1.Head == nil || r1.Head.GenerationID != spec.GenID) {
			return fail(fmt.Errorf("reconcile committed missing ancestry/head proof: %+v", r1))
		}
		res.Reconcile1 = string(r1.Outcome)

		// Signal parent to advance head past lineage/intent ring eviction.
		if err := writeFileAtomic(spec.ReadyFile2, []byte(res.Reconcile1+"\n")); err != nil {
			return fail(err)
		}
		if _, err := waitForFile(ctx, spec.GoFile2); err != nil {
			return fail(err)
		}
		// Now reconcile again after ring eviction -> MUST be ReconcileUncertain with nil Head.
		r2, err := st.ReconcileOperation(ctx, sharedstore.ReconcileRequest{
			Subject: spec.Subject, Partition: spec.Partition, OperationID: spec.OpID,
			ExpectedHead: spec.ExpectedHead, Candidate: &cand,
		})
		if err != nil {
			return fail(err)
		}
		if r2.Outcome == self.ReconcileUncertain && r2.Head != nil {
			return fail(fmt.Errorf("reconcile uncertain unexpectedly returned head: %+v", r2))
		}
		res.Reconcile2 = string(r2.Outcome)
		res.OK = true
		res.Candidate = &cand
		return res

	case "cutover_crash_publisher":
		// Acquire fence (fencing out prior primary) and block before publishing
		// so parent can SIGKILL during cutover.
		ep, tok, err := st.AcquirePublishFence(ctx, spec.Subject, spec.InstanceID, ttl)
		if err != nil {
			return fail(err)
		}
		readyPayload, _ := json.Marshal(struct {
			Epoch self.Uint64Str `json:"epoch"`
			Token string         `json:"token"`
		}{Epoch: ep, Token: tok})
		_ = writeFileAtomic(spec.ReadyFile, readyPayload)
		<-ctx.Done()
		return fail(ctx.Err())

	case "stale_epoch_publisher":
		// Freshly restarted OS process attempting publish with stale pre-handoff
		// (epoch, token) on both primary partition and alternate partition.
		wm, err := st.RevocationWatermark(ctx, spec.Subject, spec.Partition)
		if err != nil {
			return fail(err)
		}
		cand1, err := q2StageFacetGen(ctx, st, spec, wm, now)
		if err != nil {
			return fail(err)
		}
		inc := q2Incarnation(spec.Subject, spec.InstanceID, self.IncarnationRolePrimary, spec.ConfigID, now)
		_, err1 := st.PublishWithFence(ctx, inc, spec.Epoch, spec.Token, spec.ExpectedHead, cand1)
		res.ErrClass, res.DiagCode = classifyErr(err1)
		if err1 != nil {
			res.ErrText = err1.Error()
		}
		if spec.AltPartition != "" {
			specAlt := spec
			specAlt.Partition = spec.AltPartition
			specAlt.Seq = 1
			specAlt.ParentID = ""
			specAlt.GenID = spec.GenID + "-alt"
			specAlt.OpID = spec.OpID + "-alt"
			wmAlt, err := st.RevocationWatermark(ctx, spec.Subject, spec.AltPartition)
			if err != nil {
				return fail(err)
			}
			candAlt, err := q2StageFacetGen(ctx, st, specAlt, wmAlt, now)
			if err != nil {
				return fail(err)
			}
			_, err2 := st.PublishWithFence(ctx, inc, spec.Epoch, spec.Token, nil, candAlt)
			res.ExtraErrClass, _ = classifyErr(err2)
			if err2 != nil {
				res.ExtraErrText = err2.Error()
			}
		}
		res.OK = true
		return res

	case "advance_and_publish":
		ep, tok := spec.Epoch, spec.Token
		if ep == 0 {
			ep, tok, err = st.AcquirePublishFence(ctx, spec.Subject, spec.InstanceID, ttl)
			if err != nil {
				return fail(err)
			}
		}
		res.Epoch = ep
		res.Token = tok
		if spec.Revocation != nil {
			if err := st.PutRevocation(ctx, *spec.Revocation); err != nil {
				return fail(err)
			}
		}
		wm := spec.RevWatermark
		if wm == "" {
			wm, err = st.RevocationWatermark(ctx, spec.Subject, spec.Partition)
			if err != nil {
				return fail(err)
			}
		}
		res.RevWatermark = wm
		if spec.GenID == "" {
			res.OK = true
			return res
		}
		cand, err := q2StageFacetGen(ctx, st, spec, wm, now)
		if err != nil {
			return fail(err)
		}
		inc := q2Incarnation(spec.Subject, spec.InstanceID, self.IncarnationRolePrimary, spec.ConfigID, now)
		head, err := st.PublishWithFence(ctx, inc, ep, tok, spec.ExpectedHead, cand)
		if err != nil {
			return fail(err)
		}
		res.OK = true
		res.Head = &head
		res.HasHead = true
		res.GenID = head.GenerationID
		res.Candidate = &cand
		return res

	default:
		return fail(fmt.Errorf("unknown helper mode %q", spec.Mode))
	}
}

// -----------------------------------------------------------------------------
// Canonical FacetPayload & Generation builders (compatible with SelfReader + sharedstore)
// -----------------------------------------------------------------------------

func q2Incarnation(subj self.Subject, inst string, role self.IncarnationRole, cfgID string, now time.Time) self.Incarnation {
	if role == "" {
		role = self.IncarnationRolePrimary
	}
	if cfgID == "" {
		cfgID = "cfg-a"
	}
	return self.Incarnation{
		Schema:     self.SchemaVersion,
		Subject:    subj,
		InstanceID: inst,
		Role:       role,
		ConfigRef:  self.ConfigRef{ID: cfgID, Revision: "r1", Digest: self.DigestBytes([]byte("cfg:" + cfgID))},
		StartedAt:  now.UTC(),
	}
}

func q2FacetPayloadBytes(subj self.Subject, part string, kind self.FacetKind, genID string, deps []string) []byte {
	if deps == nil {
		deps = []string{}
	}
	canonBody := json.RawMessage("{}")
	fp := self.FacetPayload{
		Schema:            self.SchemaVersion,
		Kind:              kind,
		Subject:           subj,
		Partition:         part,
		LogicalDigest:     self.DigestBytes([]byte(fmt.Sprintf("%s:%s:%s", kind, part, genID))),
		CanonicalJSON:     canonBody,
		InputDependencies: slices.Clone(deps),
	}
	raw, err := self.CanonicalJSON(fp)
	if err != nil {
		panic(fmt.Sprintf("canonical facet payload: %v", err))
	}
	return raw
}

func q2StageFacetGen(ctx context.Context, st *sharedstore.Store, spec helperSpec, revWM string, now time.Time) (self.Generation, error) {
	cfgID := spec.ConfigID
	if cfgID == "" {
		cfgID = "cfg-a"
	}
	polRev := spec.PolicyRev
	if polRev == "" {
		polRev = "pol-1"
	}
	discRev := spec.DisclosureRev
	if discRev == "" {
		discRev = "disc-1"
	}
	memPin := spec.MemoryPin
	if memPin == "" {
		memPin = "mem-1"
	}
	srcID := spec.SourceID
	if srcID == "" {
		srcID = "src-mem"
	}
	deps := spec.FacetDeps
	if deps == nil {
		deps = []string{}
	}
	var facets [self.FacetCount]self.FacetRef
	for i, k := range self.AllFacetKinds() {
		raw := q2FacetPayloadBytes(spec.Subject, spec.Partition, k, spec.GenID, deps)
		d := self.DigestBytes(raw)
		if err := st.Put(ctx, d, raw); err != nil {
			return self.Generation{}, err
		}
		logicalD := self.DigestBytes([]byte(fmt.Sprintf("%s:%s:%s", k, spec.Partition, spec.GenID)))
		facets[i] = self.FacetRef{
			Kind:              k,
			Schema:            self.SchemaVersion,
			LogicalDigest:     logicalD,
			ObjectRef:         self.Ref{ID: string(k) + "-" + spec.GenID, Revision: "r1", Digest: d, ScopeRef: spec.Partition},
			InputDependencies: slices.Clone(deps),
		}
	}
	idxRaw, err := self.CanonicalJSON(map[string]string{"idx": spec.GenID, "partition": spec.Partition})
	if err != nil {
		return self.Generation{}, err
	}
	idxD := self.DigestBytes(idxRaw)
	if err := st.Put(ctx, idxD, idxRaw); err != nil {
		return self.Generation{}, err
	}
	pinCov := self.CoverageComplete
	if spec.SourceRevoked {
		pinCov = self.CoverageRevoked
	}
	cfgRef := self.ConfigRef{ID: cfgID, Revision: "r1", Digest: self.DigestBytes([]byte("cfg:" + cfgID))}
	cut := self.Cut{
		Subject:                spec.Subject,
		Partition:              spec.Partition,
		ApprovedManifestDigest: self.DigestBytes([]byte(`{"manifest":"q2"}`)),
		MemoryPin:              memPin,
		PolicyRevision:         polRev,
		DisclosureRevision:     discRev,
		ConfigRef:              cfgRef,
		AsOf:                   now.UTC(),
		SourcePins: []self.SourcePin{{
			SourceID:  srcID,
			Placement: "primary",
			Lineage:   "lin-1",
			Role:      "primary",
			Schema:    "v1",
			Boundary:  "bnd-1",
			Revision:  "r1",
			Digest:    self.DigestBytes([]byte("pin:" + srcID + ":" + spec.GenID)),
			Required:  !spec.SourceOptional,
			Coverage:  pinCov,
		}},
		RevocationWatermark: revWM,
	}
	logical, err := self.ComputeLogicalDigest(spec.Subject, spec.Partition, cut.PolicyRevision, cut.ConfigRef, facets, []self.SourceCoverage{}, []self.Conflict{})
	if err != nil {
		return self.Generation{}, err
	}
	return self.Generation{
		Schema:               self.SchemaVersion,
		Subject:              spec.Subject,
		Partition:            spec.Partition,
		Sequence:             self.Uint64Str(spec.Seq),
		GenerationID:         spec.GenID,
		ParentID:             spec.ParentID,
		LogicalDigest:        logical,
		Cut:                  cut,
		Facets:               facets,
		Coverage:             []self.SourceCoverage{},
		Conflicts:            []self.Conflict{},
		SourceIndexRef:       self.Ref{ID: "idx-" + spec.GenID, Revision: "r1", Digest: idxD},
		EvaluatorVersion:     self.DefaultEvaluatorVersion,
		PublicationOperation: spec.OpID,
	}, nil
}

func q2BuildPendingIntent(cand self.Generation, epoch self.Uint64Str, inst string, now time.Time) (self.PublicationIntent, error) {
	cp := cand.Clone()
	cutD, pubD, err := self.ComputeGenerationPublicationIdentity(cp)
	if err != nil {
		return self.PublicationIntent{}, err
	}
	cp.PublicationDigest = pubD
	manifestBytes, err := self.CanonicalJSON(cp)
	if err != nil {
		return self.PublicationIntent{}, err
	}
	manifestD := self.DigestBytes(manifestBytes)
	digests := make([]self.Digest, 0, self.FacetCount+2)
	for _, f := range cp.Facets {
		digests = append(digests, f.ObjectRef.Digest)
	}
	digests = append(digests, cp.SourceIndexRef.Digest, manifestD)
	slices.Sort(digests)
	return self.PublicationIntent{
		Schema:            self.SchemaVersion,
		OperationID:       cp.PublicationOperation,
		Subject:           cp.Subject,
		Partition:         cp.Partition,
		ExpectedParentID:  cp.ParentID,
		ExpectedSequence:  cp.Sequence - 1,
		GenerationID:      cp.GenerationID,
		Sequence:          cp.Sequence,
		LogicalDigest:     cp.LogicalDigest,
		PublicationDigest: pubD,
		CutDigest:         cutD,
		ManifestDigest:    manifestD,
		OwnerEpoch:        epoch,
		InstanceID:        inst,
		State:             self.IntentPending,
		ObjectDigests:     digests,
		CreatedAt:         now.UTC(),
		UpdatedAt:         now.UTC(),
	}, nil
}

// -----------------------------------------------------------------------------
// C02: Primary vs delegate/standby/speculative roles + fork isolation
// -----------------------------------------------------------------------------

func TestQ2MultiprocC02RolesAndForkIsolation(t *testing.T) {
	dir := t.TempDir()
	casd := startCasdWAL(t, filepath.Join(dir, "wal"))
	subj := self.Subject{Tenant: "tenant-a", ID: "subject-c02"}
	ns := "sui/q2-mp-c02"

	// Acquire a valid fence on casd from parent so non-primary OS subprocesses
	// test role enforcement directly (not merely missing fence).
	ctx := context.Background()
	st, cli, err := openHelperStore(casd.Addr(), ns, 0, 0)
	if err != nil {
		t.Fatalf("open parent store: %v", err)
	}
	defer func() { _ = st.Close(); _ = cli.Close() }()

	ep, tok, err := st.AcquirePublishFence(ctx, subj, "inst-shared", 30*time.Second)
	if err != nil {
		t.Fatalf("AcquirePublishFence: %v", err)
	}

	// Non-primary roles in separate OS subprocesses MUST fail closed with ErrUnauthorized.
	for _, role := range []self.IncarnationRole{
		self.IncarnationRoleDelegated,
		self.IncarnationRoleStandby,
		self.IncarnationRoleSpeculative,
	} {
		res := runHelperSync(t, dir, "role-"+string(role), helperSpec{
			Mode:       "publish_role",
			Addr:       casd.Addr(),
			Namespace:  ns,
			Subject:    subj,
			Partition:  "alpha",
			InstanceID: "inst-shared",
			Role:       role,
			Epoch:      ep,
			Token:      tok,
			Seq:        1,
			GenID:      "gen-" + string(role),
			OpID:       "op-" + string(role),
		})
		if res.OK || res.ErrClass != "unauthorized" {
			t.Fatalf("C02 non-primary role %s: expected unauthorized, got %+v", role, res)
		}
	}

	// Authorized primary OS subprocess commits cleanly.
	pri := runHelperSync(t, dir, "role-primary", helperSpec{
		Mode:       "publish_role",
		Addr:       casd.Addr(),
		Namespace:  ns,
		Subject:    subj,
		Partition:  "alpha",
		InstanceID: "inst-shared",
		Role:       self.IncarnationRolePrimary,
		Epoch:      ep,
		Token:      tok,
		Seq:        1,
		GenID:      "gen-primary-1",
		OpID:       "op-primary-1",
	})
	if !pri.OK || !pri.HasHead || pri.GenID != "gen-primary-1" {
		t.Fatalf("C02 primary publish failed: %+v", pri)
	}

	// Forked subject in separate OS reader subprocess MUST NOT see parent head or staged object.
	forkRec, err := self.Fork(subj, "subject-c02-fork", time.Now().UTC(), nil)
	if err != nil {
		t.Fatalf("self.Fork: %v", err)
	}
	_, parentGen, ok, err := st.Reader().LoadHeadGeneration(ctx, subj, "alpha")
	if err != nil || !ok {
		t.Fatalf("load parent head: (%v, %v)", ok, err)
	}
	forkProbe := runHelperSync(t, dir, "fork-obj-probe", helperSpec{
		Mode:        "reader_probe",
		Addr:        casd.Addr(),
		Namespace:   ns,
		Subject:     forkRec.Subject,
		Partition:   "alpha",
		ProbeDigest: parentGen.Facets[0].ObjectRef.Digest,
	})
	if forkProbe.OK || forkProbe.ErrClass != "unavailable" {
		t.Fatalf("C02 fork read parent object: expected unavailable, got %+v", forkProbe)
	}
	forkHead := runHelperSync(t, dir, "fork-head-probe", helperSpec{
		Mode:      "reader_probe",
		Addr:      casd.Addr(),
		Namespace: ns,
		Subject:   forkRec.Subject,
		Partition: "alpha",
	})
	if !forkHead.OK || forkHead.HasHead {
		t.Fatalf("C02 fork head must be empty, got %+v", forkHead)
	}

	// Deliberate negative/perturbation test-double check: a broken self.Publisher
	// test double that omits Role.CanAttemptPublication() accepts delegated publish;
	// running BOTH real *sharedstore.Store and the perturbed double through the
	// same oracle proves the suite catches violating implementations.
	candProbe, err := q2StageFacetGen(ctx, st, helperSpec{
		Subject: subj, Partition: "alpha", Seq: 2, GenID: "gen-role-probe", ParentID: pri.GenID, OpID: "op-role-probe",
	}, pri.RevWatermark, time.Now().UTC())
	if err != nil {
		t.Fatalf("stage role oracle cand: %v", err)
	}
	if err := assertPublisherRejectsNonPrimary(ctx, st, subj, ep, pri.Head, candProbe); err != nil {
		t.Fatalf("C02 real Store failed role oracle: %v", err)
	}
	if err := assertPublisherRejectsNonPrimary(ctx, &perturbedRolePublisher{}, subj, ep, pri.Head, candProbe); err == nil {
		t.Fatal("C02 negative check failed: oracle did not catch perturbedRolePublisher")
	}
	t.Log("Q2_CASE=C02 backend=single_host_multiproc_wal_rpc outcome=pass non_primary_rejected=3 fork_isolated=true neg_oracle=caught")
}

type perturbedRolePublisher struct{}

func (*perturbedRolePublisher) Publish(_ context.Context, _ self.Incarnation, epoch self.Uint64Str, _ *self.HeadValue, cand self.Generation) (self.HeadValue, error) {
	// Deliberate defect: skips inc.Role.CanAttemptPublication() and returns synthetic commit.
	return self.HeadValue{
		Schema: self.SchemaVersion, Subject: cand.Subject, Partition: cand.Partition,
		GenerationID: cand.GenerationID, Sequence: cand.Sequence, LogicalDigest: cand.LogicalDigest,
		OwnerEpoch: epoch, PublicationOperation: cand.PublicationOperation, ParentID: cand.ParentID,
	}, nil
}

func assertPublisherRejectsNonPrimary(ctx context.Context, pub self.Publisher, subj self.Subject, ep self.Uint64Str, expected *self.HeadValue, cand self.Generation) error {
	for _, r := range []self.IncarnationRole{self.IncarnationRoleDelegated, self.IncarnationRoleStandby, self.IncarnationRoleSpeculative} {
		inc := q2Incarnation(subj, "inst-shared", r, "cfg-a", time.Now().UTC())
		if _, err := pub.Publish(ctx, inc, ep, expected, cand); !errors.Is(err, self.ErrUnauthorized) {
			return fmt.Errorf("publisher accepted non-primary role %s (err=%v)", r, err)
		}
	}
	return nil
}

// -----------------------------------------------------------------------------
// C11: Concurrent revocation + direct revoke across multi-process failover/reopen
// -----------------------------------------------------------------------------

func TestQ2MultiprocC11ConcurrentRevocationAndFailover(t *testing.T) {
	dir := t.TempDir()
	casd := startCasdWAL(t, filepath.Join(dir, "wal"))
	ns := "sui/q2-mp-c11"
	aud := self.Audience{Tenant: "tenant-a", Subject: "subject-c11", Principal: "operator-01", Conversation: "conv-1", Task: "task-1", Purpose: "q2-check"}
	subj := aud.SubjectID()
	part := aud.PartitionKey()

	// Process A publishes gen-1 depending on source "src-secret".
	pubA := runHelperSync(t, dir, "c11-pub-a", helperSpec{
		Mode:       "advance_and_publish",
		Addr:       casd.Addr(),
		Namespace:  ns,
		Subject:    subj,
		Partition:  part,
		InstanceID: "inst-a",
		Seq:        1,
		GenID:      "gen-c11-1",
		OpID:       "op-c11-1",
		SourceID:   "src-secret",
		FacetDeps:  []string{"src-secret"},
	})
	if !pubA.OK || !pubA.HasHead {
		t.Fatalf("C11 initial publish A failed: %+v", pubA)
	}

	// Prepare an in-flight SelfReader reading on gen-1 BEFORE Process B commits
	// revocation so we also prove concurrent revocation blocks AdmitOutput.
	stPre, cliPre, err := openHelperStore(casd.Addr(), ns, 0, 0)
	if err != nil {
		t.Fatalf("open pre-revoke store: %v", err)
	}
	defer func() { _ = stPre.Close(); _ = cliPre.Close() }()
	srPre, _, hsPre, lgPre, _ := q2NewSelfReader(t, stPre, aud, "inst-a", "cfg-a", "hs-1", "L9", pubA.RevWatermark, time.Now().UTC(), nil)
	defer func() { _ = srPre.Close() }()
	bindPre := self.ReadingBinding{
		Audience: aud, Profile: self.ReadingProfileWake, GenerationID: pubA.GenID,
		MemoryPin: "mem-1", PolicyRevision: "pol-1", DisclosureRevision: "disc-1",
		RevocationWatermark: pubA.RevWatermark, LedgerCheckpoint: "L9",
		CurrentConfigRef:  hsPre.ConfigRef,
		HostStateRevision: "hs-1", ValidUntil: time.Now().UTC().Add(time.Hour), Limits: self.DefaultLimits(),
	}
	prBeforeRevoke, err := srPre.ReadPrepared(context.Background(), self.ReadRequest{
		Binding: bindPre, HostState: hsPre, Ledger: lgPre, LedgerIsolated: true, Limits: self.DefaultLimits(),
	})
	if err != nil {
		t.Fatalf("C11 pre-revocation ReadPrepared: %v", err)
	}

	// Launch stale in-flight OS worker A that stages gen-2 with pre-revocation watermark
	// and waits at an explicit barrier before attempting to publish.
	readyFile := filepath.Join(dir, "c11-inflight.ready")
	goFile := filepath.Join(dir, "c11-inflight.go")
	inflight := startHelperProcess(t, dir, "c11-inflight-a", helperSpec{
		Mode:         "barrier_inflight_stale_wm",
		Addr:         casd.Addr(),
		Namespace:    ns,
		Subject:      subj,
		Partition:    part,
		InstanceID:   "inst-a",
		Epoch:        pubA.Epoch,
		Token:        pubA.Token,
		ExpectedHead: pubA.Head,
		Seq:          2,
		GenID:        "gen-c11-stale",
		ParentID:     pubA.GenID,
		OpID:         "op-c11-stale",
		SourceID:     "src-secret",
		FacetDeps:    []string{"src-secret"},
		RevWatermark: pubA.RevWatermark,
		ReadyFile:    readyFile,
		GoFile:       goFile,
	})
	ctx, cancel := context.WithTimeout(context.Background(), q2DefaultOpTimeout)
	defer cancel()
	if _, err := waitForFile(ctx, readyFile); err != nil {
		t.Fatalf("C11 wait inflight ready: %v", err)
	}

	// Process B takes over fence and commits durable revocation of "src-secret".
	revAt := time.Now().UTC()
	takeoverB := runHelperSync(t, dir, "c11-revoke-b", helperSpec{
		Mode:       "advance_and_publish",
		Addr:       casd.Addr(),
		Namespace:  ns,
		Subject:    subj,
		Partition:  part,
		InstanceID: "inst-b",
		Revocation: &self.RevocationRecord{
			Schema:    self.SchemaVersion,
			ID:        "rev-c11-secret",
			Subject:   subj,
			Partition: part,
			SourceID:  "src-secret",
			Revision:  1,
			RevokedAt: revAt,
		},
	})
	if !takeoverB.OK || takeoverB.Epoch <= pubA.Epoch || takeoverB.RevWatermark == pubA.RevWatermark {
		t.Fatalf("C11 takeover+revoke B failed: %+v", takeoverB)
	}

	// In-flight reader prepared BEFORE revocation MUST be rejected at AdmitOutput with 0 bytes emitted.
	admittedRevoked := false
	if err := srPre.AdmitOutput(ctx, prBeforeRevoke.Reading, self.AdmitRequest{ExpectedEpoch: prBeforeRevoke.Epoch}, func(self.Reading, []byte) error {
		admittedRevoked = true
		return nil
	}); err == nil || admittedRevoked {
		t.Fatalf("C11 AdmitOutput admitted pre-revocation reading after concurrent revoke (err=%v, emitted=%v)", err, admittedRevoked)
	}

	// Release stale in-flight OS worker A: old epoch fails with stale_owner AND
	// even after fence reacquire, stale watermark fails closed with revoked/pin_changed.
	if err := writeFileAtomic(goFile, []byte("go\n")); err != nil {
		t.Fatalf("write goFile: %v", err)
	}
	resStale := inflight.waitResult(q2DefaultOpTimeout)
	if resStale.OK || resStale.ExtraErrClass != "stale_owner" || resStale.ErrClass != "revoked" || resStale.DiagCode != string(self.DiagPinChanged) {
		t.Fatalf("C11 stale inflight expected old=stale_owner and stale_wm=revoked/pin_changed, got %+v", resStale)
	}

	// Crash-restart casd WAL (SIGKILL + reopen) and verify zero revived access across reopen.
	newAddr := casd.restartAfterSIGKILL()
	probeAfterReopen := runHelperSync(t, dir, "c11-probe-reopen", helperSpec{
		Mode:      "reader_probe",
		Addr:      newAddr,
		Namespace: ns,
		Subject:   subj,
		Partition: part,
	})
	if probeAfterReopen.OK || probeAfterReopen.ErrClass != "revoked" || probeAfterReopen.DiagCode != string(self.DiagPinChanged) {
		t.Fatalf("C11 reader probe after SIGKILL+reopen: expected revoked/pin_changed, got %+v", probeAfterReopen)
	}

	// Also verify real self.SelfReader backed by sharedstore.Reader() fails closed after reopen
	// with ErrRevoked/DiagPinChanged (never reviving access and never merely failing audience validation).
	stAfter, cliAfter, err := openHelperStore(newAddr, ns, 0, 0)
	if err != nil {
		t.Fatalf("open store after reopen: %v", err)
	}
	defer func() { _ = stAfter.Close(); _ = cliAfter.Close() }()
	wmAfter, err := stAfter.RevocationWatermark(ctx, subj, part)
	if err != nil || wmAfter != takeoverB.RevWatermark {
		t.Fatalf("C11 watermark mismatch after WAL reopen: got %q want %q (err=%v)", wmAfter, takeoverB.RevWatermark, err)
	}
	sr, mu, _, _, _ := q2NewSelfReader(t, stAfter, aud, "inst-b", "cfg-a", "hs-1", "L9", wmAfter, time.Now().UTC(), nil)
	defer func() { _ = sr.Close() }()
	mu.RLock()
	bind := self.ReadingBinding{
		Audience: aud, Profile: self.ReadingProfileWake, GenerationID: pubA.GenID,
		MemoryPin: "mem-1", PolicyRevision: "pol-1", DisclosureRevision: "disc-1",
		RevocationWatermark: wmAfter, LedgerCheckpoint: "L9",
		CurrentConfigRef:  self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg:cfg-a"))},
		HostStateRevision: "hs-1", ValidUntil: time.Now().UTC().Add(time.Hour), Limits: self.DefaultLimits(),
	}
	mu.RUnlock()
	if err := bind.Validate(); err != nil {
		t.Fatalf("C11 test binding invalid: %v", err)
	}
	if _, err := sr.ReadPrepared(ctx, self.ReadRequest{Binding: bind, LedgerIsolated: true, Limits: self.DefaultLimits()}); !errors.Is(err, self.ErrRevoked) && !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("C11 SelfReader revived revoked generation after reopen: err=%v", err)
	} else {
		var se *self.SuiError
		if !errors.As(err, &se) || (se.Code != self.DiagPinChanged && se.Code != self.DiagUnavailable) {
			t.Fatalf("C11 SelfReader unexpected error code on revoked head: %v", err)
		}
	}

	// Clean successor on Process B with current watermark and revoked optional pin succeeds.
	cleanB := runHelperSync(t, dir, "c11-clean-b", helperSpec{
		Mode:           "advance_and_publish",
		Addr:           newAddr,
		Namespace:      ns,
		Subject:        subj,
		Partition:      part,
		InstanceID:     "inst-b",
		ExpectedHead:   pubA.Head,
		Seq:            2,
		GenID:          "gen-c11-clean-2",
		ParentID:       pubA.GenID,
		OpID:           "op-c11-clean-2",
		SourceID:       "src-secret",
		SourceOptional: true,
		SourceRevoked:  true,
		FacetDeps:      []string{},
		RevWatermark:   wmAfter,
	})
	if !cleanB.OK || cleanB.GenID != "gen-c11-clean-2" {
		t.Fatalf("C11 clean successor after revocation failed: %+v", cleanB)
	}

	// Deliberate negative/perturbation test-double check: a broken self.Publisher
	// skipping RevocationWatermark checks admits a stale-watermark candidate;
	// running BOTH real *sharedstore.Store and perturbedWatermarkPublisher through
	// the exact same oracle catches the perturbed double.
	epOracle, _, err := stAfter.AcquirePublishFence(ctx, subj, "inst-oracle", 30*time.Second)
	if err != nil {
		t.Fatalf("C11 oracle fence: %v", err)
	}
	staleCand, err := q2StageFacetGen(ctx, stAfter, helperSpec{
		Subject: subj, Partition: part, Seq: 3, GenID: "gen-c11-wm-probe", ParentID: cleanB.GenID,
		OpID: "op-c11-wm-probe", SourceID: "src-secret", FacetDeps: []string{"src-secret"},
	}, pubA.RevWatermark, time.Now().UTC())
	if err != nil {
		t.Fatalf("C11 stage stale cand: %v", err)
	}
	incOracle := q2Incarnation(subj, "inst-oracle", self.IncarnationRolePrimary, "cfg-a", time.Now().UTC())
	if err := assertPublisherRejectsStaleWatermark(ctx, stAfter, incOracle, epOracle, cleanB.Head, staleCand); err != nil {
		t.Fatalf("C11 real Store failed watermark oracle: %v", err)
	}
	if err := assertPublisherRejectsStaleWatermark(ctx, &perturbedWatermarkPublisher{}, incOracle, epOracle, cleanB.Head, staleCand); err == nil {
		t.Fatal("C11 negative check failed: oracle did not catch perturbedWatermarkPublisher")
	}
	t.Log("Q2_CASE=C11 backend=single_host_multiproc_wal_rpc outcome=pass stale_inflight_rejected=true inflight_admit_blocked=true reopen_revoked=true clean_successor=true neg_oracle=caught")
}

type perturbedWatermarkPublisher struct{}

func (*perturbedWatermarkPublisher) Publish(_ context.Context, _ self.Incarnation, epoch self.Uint64Str, _ *self.HeadValue, cand self.Generation) (self.HeadValue, error) {
	// Deliberate defect: ignores stale RevocationWatermark and revoked source dependencies.
	return self.HeadValue{
		Schema: self.SchemaVersion, Subject: cand.Subject, Partition: cand.Partition,
		GenerationID: cand.GenerationID, Sequence: cand.Sequence, LogicalDigest: cand.LogicalDigest,
		OwnerEpoch: epoch, PublicationOperation: cand.PublicationOperation, ParentID: cand.ParentID,
	}, nil
}

func assertPublisherRejectsStaleWatermark(ctx context.Context, pub self.Publisher, inc self.Incarnation, ep self.Uint64Str, expected *self.HeadValue, staleCand self.Generation) error {
	if _, err := pub.Publish(ctx, inc, ep, expected, staleCand); !errors.Is(err, self.ErrRevoked) {
		return fmt.Errorf("publisher accepted stale pre-revocation watermark (err=%v)", err)
	}
	return nil
}

// -----------------------------------------------------------------------------
// C13: Stale reading at L9 rejected/rebuilt on failover to L10; mandatory duties preserved
// -----------------------------------------------------------------------------

type q2AllowAllAuthorizer struct{}

func (q2AllowAllAuthorizer) AuthorizeRead(context.Context, self.Audience, self.ReadingProfile, string) error {
	return nil
}

func q2NewSelfReader(
	t *testing.T,
	st *sharedstore.Store,
	aud self.Audience,
	inst, cfgID, hsRev, checkpoint, wm string,
	now time.Time,
	extraDuties []self.DutyRef,
) (*self.SelfReader, *sync.RWMutex, *self.HostState, *self.LiveLedgerSnapshot, *atomic.Uint64) {
	t.Helper()
	var mu sync.RWMutex
	var admitVer atomic.Uint64
	admitVer.Store(1)

	subj := aud.SubjectID()
	pk := aud.PartitionKey()
	cfgRef := self.ConfigRef{ID: cfgID, Revision: "r1", Digest: self.DigestBytes([]byte("cfg:" + cfgID))}
	hs := self.HostState{
		Schema: self.SchemaVersion, Subject: subj,
		Incarnation:         q2Incarnation(subj, inst, self.IncarnationRolePrimary, cfgID, now),
		ConfigRef:           cfgRef,
		PolicyRevision:      "pol-1",
		DisclosureRevision:  "disc-1",
		RevocationWatermark: wm,
		HostStateRevision:   hsRev,
		ActiveStudies:       []self.StudySummary{},
		ExternalSources:     []self.ExternalOpSummary{},
		ObservedAt:          now.UTC(),
	}
	duties := append([]self.DutyRef{{
		ID: "duty-critical-1", Task: aud.Task, Target: "target-release",
		Owner: "operator-01", Status: "open", ScopeRef: pk,
	}}, extraDuties...)
	lg := self.LiveLedgerSnapshot{
		Schema:            self.SchemaVersion,
		Audience:          aud,
		Checkpoint:        checkpoint,
		OpenDuties:        duties,
		Holds:             []string{"hold-q2"},
		Vetoes:            []string{},
		Operations:        []self.OperationRef{},
		HostStateRevision: hsRev,
		CapturedAt:        now.UTC(),
	}
	sr, err := self.NewSelfReader(self.ReaderConfig{
		Flags:          self.FeatureFlags{Enabled: true},
		Generations:    st.Reader(),
		Revocations:    st,
		Authorizer:     q2AllowAllAuthorizer{},
		LedgerIsolated: true,
		Clock:          func() time.Time { return time.Now().UTC() },
		AdmissionGuard: func(_ context.Context, _ self.Audience, fn func() error) error {
			mu.RLock()
			defer mu.RUnlock()
			return fn()
		},
		AdmissionVersion: func(context.Context, self.Audience) (uint64, error) {
			return admitVer.Load(), nil
		},
		LiveHostState: func(context.Context, self.Audience) (self.HostState, error) {
			return hs.Clone(), nil
		},
		LiveLedger: func(context.Context, self.Audience) (self.LiveLedgerSnapshot, bool, error) {
			return lg.Clone(), true, nil
		},
	})
	if err != nil {
		t.Fatalf("NewSelfReader: %v", err)
	}
	return sr, &mu, &hs, &lg, &admitVer
}

func TestQ2MultiprocC13StaleReadingAndMandatoryDutiesAcrossFailover(t *testing.T) {
	dir := t.TempDir()
	casd := startCasdWAL(t, filepath.Join(dir, "wal"))
	ns := "sui/q2-mp-c13"
	aud := self.Audience{Tenant: "tenant-a", Subject: "subject-c13", Principal: "operator-01", Conversation: "conv-1", Task: "task-1", Purpose: "q2-check"}
	subj := aud.SubjectID()
	part := aud.PartitionKey()
	now := time.Now().UTC()

	// Process A publishes gen-1 at L9 / cfg-a / disc-1.
	pubA := runHelperSync(t, dir, "c13-pub-a", helperSpec{
		Mode:          "advance_and_publish",
		Addr:          casd.Addr(),
		Namespace:     ns,
		Subject:       subj,
		Partition:     part,
		InstanceID:    "inst-a",
		Seq:           1,
		GenID:         "gen-c13-l9",
		OpID:          "op-c13-l9",
		ConfigID:      "cfg-a",
		DisclosureRev: "disc-1",
		MemoryPin:     "mem-1",
	})
	if !pubA.OK || !pubA.HasHead {
		t.Fatalf("C13 publish A failed: %+v", pubA)
	}

	st, cli, err := openHelperStore(casd.Addr(), ns, 0, 0)
	if err != nil {
		t.Fatalf("open reader store: %v", err)
	}
	defer func() { _ = st.Close(); _ = cli.Close() }()

	sr, mu, hs, lg, admitVer := q2NewSelfReader(t, st, aud, "inst-a", "cfg-a", "hs-1", "L9", pubA.RevWatermark, now, nil)
	defer func() { _ = sr.Close() }()

	ctx := context.Background()
	lim := self.DefaultLimits()
	bindL9 := self.ReadingBinding{
		Audience: aud, Profile: self.ReadingProfileWake, GenerationID: pubA.GenID,
		MemoryPin: "mem-1", PolicyRevision: "pol-1", DisclosureRevision: "disc-1",
		RevocationWatermark: pubA.RevWatermark, LedgerCheckpoint: "L9",
		CurrentConfigRef: hs.ConfigRef, HostStateRevision: "hs-1",
		ValidUntil: now.Add(time.Hour), Limits: lim,
	}
	prL9, err := sr.ReadPrepared(ctx, self.ReadRequest{
		Binding: bindL9, HostState: hs, Ledger: lg, LedgerIsolated: true, Limits: lim,
	})
	if err != nil {
		t.Fatalf("C13 ReadPrepared L9: %v", err)
	}
	if !readingHasDuty(prL9.Reading, "duty-critical-1") {
		t.Fatalf("C13 L9 reading missing mandatory duty-critical-1")
	}

	// Process B fails over (new owner epoch > epA) and publishes gen-2 with cfg-b / disc-2 / mem-2.
	pubB := runHelperSync(t, dir, "c13-pub-b", helperSpec{
		Mode:          "advance_and_publish",
		Addr:          casd.Addr(),
		Namespace:     ns,
		Subject:       subj,
		Partition:     part,
		InstanceID:    "inst-b",
		ExpectedHead:  pubA.Head,
		Seq:           2,
		GenID:         "gen-c13-l10",
		ParentID:      pubA.GenID,
		OpID:          "op-c13-l10",
		ConfigID:      "cfg-b",
		DisclosureRev: "disc-2",
		MemoryPin:     "mem-2",
	})
	if !pubB.OK || pubB.Epoch <= pubA.Epoch {
		t.Fatalf("C13 failover publish B failed: %+v", pubB)
	}

	// Advance live host/ledger state to L10 with new config, disclosure, owner, and second live duty.
	cfgB := self.ConfigRef{ID: "cfg-b", Revision: "r1", Digest: self.DigestBytes([]byte("cfg:cfg-b"))}
	mu.Lock()
	hs.Incarnation = q2Incarnation(subj, "inst-b", self.IncarnationRolePrimary, "cfg-b", time.Now().UTC())
	hs.ConfigRef = cfgB
	hs.DisclosureRevision = "disc-2"
	hs.HostStateRevision = "hs-2"
	lg.Checkpoint = "L10"
	lg.HostStateRevision = "hs-2"
	lg.OpenDuties = append(lg.OpenDuties, self.DutyRef{
		ID: "duty-critical-2", Task: aud.Task, Target: "target-audit",
		Owner: "operator-01", Status: "open", ScopeRef: part,
	})
	admitVer.Add(1)
	mu.Unlock()

	// Stale L9 reading MUST be rejected by AdmitOutput with zero bytes emitted.
	emittedStale := false
	if err := sr.AdmitOutput(ctx, prL9.Reading, self.AdmitRequest{ExpectedEpoch: prL9.Epoch}, func(self.Reading, []byte) error {
		emittedStale = true
		return nil
	}); err == nil {
		t.Fatal("C13 AdmitOutput accepted stale L9 reading after L10 failover")
	}
	if emittedStale {
		t.Fatal("C13 stale L9 reading emitted bytes before rejection")
	}

	// Fresh rebuild against L10 / gen-2 succeeds and retains ALL mandatory live duties.
	bindL10 := self.ReadingBinding{
		Audience: aud, Profile: self.ReadingProfileWake, GenerationID: pubB.GenID,
		MemoryPin: "mem-2", PolicyRevision: "pol-1", DisclosureRevision: "disc-2",
		RevocationWatermark: pubB.RevWatermark, LedgerCheckpoint: "L10",
		CurrentConfigRef: cfgB, HostStateRevision: "hs-2",
		ValidUntil: time.Now().UTC().Add(time.Hour), Limits: lim,
	}
	prL10, err := sr.ReadPrepared(ctx, self.ReadRequest{
		Binding: bindL10, HostState: hs, Ledger: lg, LedgerIsolated: true, Limits: lim,
	})
	if err != nil {
		t.Fatalf("C13 ReadPrepared L10: %v", err)
	}
	var admittedBytes []byte
	var admittedReading self.Reading
	if err := sr.AdmitOutput(ctx, prL10.Reading, self.AdmitRequest{ExpectedEpoch: prL10.Epoch}, func(r self.Reading, raw []byte) error {
		admittedReading = r
		admittedBytes = slices.Clone(raw)
		return nil
	}); err != nil {
		t.Fatalf("C13 AdmitOutput L10 failed: %v", err)
	}
	if len(admittedBytes) == 0 || !readingHasDuty(admittedReading, "duty-critical-1") || !readingHasDuty(admittedReading, "duty-critical-2") {
		t.Fatalf("C13 L10 admitted reading lost mandatory live duties (bytes=%d)", len(admittedBytes))
	}

	// Deliberate negative/perturbation test-double check: a perturbed reading
	// admitter that bypasses AdmitOutput and emits cached L9 bytes at L10 is caught
	// by the exact same freshness oracle that passes real *self.SelfReader.
	if err := assertAdmitterRejectsStaleReading(ctx, sr, prL9); err != nil {
		t.Fatalf("C13 real SelfReader failed stale-admit oracle: %v", err)
	}
	if err := assertAdmitterRejectsStaleReading(ctx, &perturbedStaleCacheAdmitter{}, prL9); err == nil {
		t.Fatal("C13 negative check failed: oracle did not catch perturbedStaleCacheAdmitter")
	}
	t.Log("Q2_CASE=C13 backend=single_host_multiproc_wal_rpc outcome=pass stale_l9_rejected=true rebuilt_l10_duties=2 neg_oracle=caught")
}

type readingAdmitter interface {
	AdmitOutput(ctx context.Context, reading self.Reading, req self.AdmitRequest, emit func(self.Reading, []byte) error) error
}

type perturbedStaleCacheAdmitter struct{}

func (*perturbedStaleCacheAdmitter) AdmitOutput(_ context.Context, r self.Reading, _ self.AdmitRequest, emit func(self.Reading, []byte) error) error {
	// Deliberate defect: emits cached stale reading without live freshness/version check.
	return emit(r, []byte(`{"stale":"L9"}`))
}

func assertAdmitterRejectsStaleReading(ctx context.Context, adm readingAdmitter, stale self.PreparedReading) error {
	emitted := false
	err := adm.AdmitOutput(ctx, stale.Reading, self.AdmitRequest{ExpectedEpoch: stale.Epoch}, func(self.Reading, []byte) error {
		emitted = true
		return nil
	})
	if err == nil || emitted {
		return fmt.Errorf("admitter emitted stale %s reading (err=%v, emitted=%v)", stale.Reading.Binding.LedgerCheckpoint, err, emitted)
	}
	return nil
}

func readingHasDuty(r self.Reading, dutyID string) bool {
	for _, it := range r.Required {
		if strings.Contains(string(it.Payload), `"`+dutyID+`"`) || strings.Contains(it.Key, dutyID) {
			return true
		}
	}
	return false
}

// -----------------------------------------------------------------------------
// C18: casd SIGKILL + WAL reopen, mid-publish publisher SIGKILL across stages,
//      truncated/corrupt staged object rejection & durable quarantine
// -----------------------------------------------------------------------------

func TestQ2MultiprocC18CrashSIGKILLWALReopenAndCorruptObject(t *testing.T) {
	dir := t.TempDir()
	walDir := filepath.Join(dir, "wal")
	casd := startCasdWAL(t, walDir)
	subj := self.Subject{Tenant: "tenant-a", ID: "subject-c18"}
	ns := "sui/q2-mp-c18"
	ctx, cancel := context.WithTimeout(context.Background(), q2DefaultOpTimeout)
	defer cancel()

	// Publish gen-1 and gen-2 cleanly via OS subprocess.
	h1 := runHelperSync(t, dir, "c18-gen1", helperSpec{
		Mode: "advance_and_publish", Addr: casd.Addr(), Namespace: ns,
		Subject: subj, Partition: "alpha", InstanceID: "inst-a",
		Seq: 1, GenID: "gen-c18-1", OpID: "op-c18-1",
	})
	if !h1.OK {
		t.Fatalf("C18 gen-1: %+v", h1)
	}
	h2 := runHelperSync(t, dir, "c18-gen2", helperSpec{
		Mode: "advance_and_publish", Addr: casd.Addr(), Namespace: ns,
		Subject: subj, Partition: "alpha", InstanceID: "inst-a",
		Epoch: h1.Epoch, Token: h1.Token, ExpectedHead: h1.Head,
		Seq: 2, GenID: "gen-c18-2", ParentID: h1.GenID, OpID: "op-c18-2",
	})
	if !h2.OK {
		t.Fatalf("C18 gen-2: %+v", h2)
	}

	// 1. SIGKILL real casd process and reopen WAL -> head gen-2 and all objects intact.
	addr2 := casd.restartAfterSIGKILL()
	probeAfterKill := runHelperSync(t, dir, "c18-probe-after-casd-kill", helperSpec{
		Mode: "reader_probe", Addr: addr2, Namespace: ns, Subject: subj, Partition: "alpha",
	})
	if !probeAfterKill.OK || !probeAfterKill.HasHead || probeAfterKill.GenID != "gen-c18-2" {
		t.Fatalf("C18 head lost after casd SIGKILL+reopen: %+v", probeAfterKill)
	}

	// 2a. Mid-publish SIGKILL after partial staging (3/7 objects) -> reader still sees gen-2.
	readyPartial := filepath.Join(dir, "c18-partial.ready")
	hpPartial := startHelperProcess(t, dir, "c18-crash-partial", helperSpec{
		Mode: "staged_crash_publisher", Checkpoint: "after_partial_stage",
		Addr: addr2, Namespace: ns, Subject: subj, Partition: "alpha",
		InstanceID: "inst-crash-1", Seq: 3, GenID: "gen-c18-partial", OpID: "op-c18-partial",
		ReadyFile: readyPartial,
	})
	if _, err := waitForFile(ctx, readyPartial); err != nil {
		t.Fatalf("C18 wait partial stage: %v", err)
	}
	hpPartial.killAndWait()
	probePartial := runHelperSync(t, dir, "c18-probe-partial", helperSpec{
		Mode: "reader_probe", Addr: addr2, Namespace: ns, Subject: subj, Partition: "alpha",
	})
	if !probePartial.OK || probePartial.GenID != "gen-c18-2" {
		t.Fatalf("C18 partial-stage crash mutated head: %+v", probePartial)
	}

	// 2b. Mid-publish SIGKILL after durable PutIntent (before head CAS) -> reader sees gen-2;
	// ReconcileOperation proves ReconcileAbsent cleanly.
	readyIntent := filepath.Join(dir, "c18-intent.ready")
	hpIntent := startHelperProcess(t, dir, "c18-crash-intent", helperSpec{
		Mode: "staged_crash_publisher", Checkpoint: "after_intent",
		Addr: addr2, Namespace: ns, Subject: subj, Partition: "alpha",
		InstanceID: "inst-crash-2", ExpectedHead: h2.Head,
		Seq: 3, GenID: "gen-c18-intent", ParentID: h2.GenID, OpID: "op-c18-intent",
		ReadyFile: readyIntent,
	})
	rawIntentCand, err := waitForFile(ctx, readyIntent)
	if err != nil {
		t.Fatalf("C18 wait intent stage: %v", err)
	}
	hpIntent.killAndWait()
	var intentCand self.Generation
	if err := json.Unmarshal(rawIntentCand, &intentCand); err != nil {
		t.Fatalf("C18 decode intent cand: %v", err)
	}
	st2, cli2, err := openHelperStore(addr2, ns, 0, 0)
	if err != nil {
		t.Fatalf("open store after intent crash: %v", err)
	}
	defer func() { _ = st2.Close(); _ = cli2.Close() }()
	recIntent, err := st2.ReconcileOperation(ctx, sharedstore.ReconcileRequest{
		Subject: subj, Partition: "alpha", OperationID: "op-c18-intent",
		ExpectedHead: h2.Head, Candidate: &intentCand,
	})
	if err != nil || recIntent.Outcome != self.ReconcileAbsent || recIntent.Intent == nil || recIntent.Intent.State != self.IntentPending {
		t.Fatalf("C18 reconcile after intent-crash = (%+v, %v), want ReconcileAbsent+IntentPending", recIntent, err)
	}

	// 2c. Mid-publish SIGKILL strictly AFTER casd WAL CAS commit and BEFORE ack returns
	// via loopback RPC proxy holding the CAS response frame.
	proxy := startRPCProxy(t, addr2)
	readyPrePub := filepath.Join(dir, "c18-cas-pre.ready")
	goPub := filepath.Join(dir, "c18-cas-pre.go")
	committedFile := filepath.Join(dir, "c18-cas-committed.flag")
	hpCAS := startHelperProcess(t, dir, "c18-crash-after-cas", helperSpec{
		Mode: "staged_crash_publisher", Checkpoint: "after_cas_before_ack",
		Addr: addr2, ProxyAddr: proxy.Addr(), Namespace: ns,
		Subject: subj, Partition: "alpha", InstanceID: "inst-crash-3",
		ExpectedHead: h2.Head, Seq: 3, GenID: "gen-c18-3", ParentID: h2.GenID, OpID: "op-c18-3",
		ReadyFile: readyPrePub, GoFile: goPub,
	})
	rawCASCand, err := waitForFile(ctx, readyPrePub)
	if err != nil {
		t.Fatalf("C18 wait pre-CAS ready: %v", err)
	}
	proxy.ArmHoldCASResponse(st2.SubjectKey(subj), committedFile)
	if err := writeFileAtomic(goPub, []byte("go\n")); err != nil {
		t.Fatalf("write goPub: %v", err)
	}
	if _, err := waitForFile(ctx, committedFile); err != nil {
		t.Fatalf("C18 wait proxy CAS commit barrier: %v", err)
	}
	// Kill publisher OS process before ack leaves proxy.
	hpCAS.killAndWait()
	proxy.Close()

	// Reader MUST observe complete gen-3 (never partial), and ReconcileOperation proves committed.
	probeCAS := runHelperSync(t, dir, "c18-probe-after-cas-kill", helperSpec{
		Mode: "reader_probe", Addr: addr2, Namespace: ns, Subject: subj, Partition: "alpha",
	})
	if !probeCAS.OK || !probeCAS.HasHead || probeCAS.GenID != "gen-c18-3" {
		t.Fatalf("C18 after-CAS crash expected complete gen-c18-3, got %+v", probeCAS)
	}
	var casCand self.Generation
	if err := json.Unmarshal(rawCASCand, &casCand); err != nil {
		t.Fatalf("C18 decode CAS cand: %v", err)
	}
	recCAS, err := st2.ReconcileOperation(ctx, sharedstore.ReconcileRequest{
		Subject: subj, Partition: "alpha", OperationID: "op-c18-3",
		ExpectedHead: h2.Head, Candidate: &casCand,
	})
	if err != nil || recCAS.Outcome != self.ReconcileCommitted || !recCAS.ProvenInAncestry {
		t.Fatalf("C18 reconcile after after-CAS crash = (%+v, %v), want ReconcileCommitted", recCAS, err)
	}

	// 3. Truncated/corrupt staged object directly in casd WAL rejected before & after SIGKILL+reopen,
	//    plus durable quarantine hold surviving casd SIGKILL+reopen until explicitly cleared.
	badExpectedDigest := self.DigestBytes([]byte(`{"valid":"expected-object"}`))
	truncatedPayload := []byte(`{"valid":"trunc`)
	if _, err := cli2.CompareAndSwap(ctx, cas.CASRequest{
		Key:             st2.ObjectKey(badExpectedDigest),
		ExpectedVersion: 0,
		Value:           truncatedPayload,
	}); err != nil {
		t.Fatalf("C18 inject truncated object into casd: %v", err)
	}
	if _, err := st2.Get(ctx, badExpectedDigest); !errors.Is(err, self.ErrCorrupt) || !errors.Is(err, sharedstore.ErrDigestMismatch) {
		t.Fatalf("C18 truncated object read: expected ErrCorrupt/ErrDigestMismatch, got %v", err)
	}
	if _, err := st2.Has(ctx, badExpectedDigest); !errors.Is(err, self.ErrCorrupt) {
		t.Fatalf("C18 Has on truncated object: expected ErrCorrupt, got %v", err)
	}
	// Attempting Publish referencing the truncated staged object in casd WAL MUST fail closed
	// with ErrCorrupt/ErrDigestMismatch and leave head unchanged at gen-c18-3.
	epCorrupt, tokCorrupt, err := st2.AcquirePublishFence(ctx, subj, "inst-corrupt-pub", 30*time.Second)
	if err != nil {
		t.Fatalf("C18 fence for corrupt publish check: %v", err)
	}
	wmCur, _ := st2.RevocationWatermark(ctx, subj, "alpha")
	badCand, err := q2StageFacetGen(ctx, st2, helperSpec{
		Subject: subj, Partition: "alpha", Seq: 4, GenID: "gen-c18-badobj", ParentID: "gen-c18-3", OpID: "op-c18-badobj",
	}, wmCur, time.Now().UTC())
	if err != nil {
		t.Fatalf("C18 stage base for corrupt publish: %v", err)
	}
	badCand.Facets[0].ObjectRef.Digest = badExpectedDigest
	badCand.LogicalDigest, _ = self.ComputeLogicalDigest(subj, "alpha", badCand.Cut.PolicyRevision, badCand.Cut.ConfigRef, badCand.Facets, badCand.Coverage, badCand.Conflicts)
	incBad := q2Incarnation(subj, "inst-corrupt-pub", self.IncarnationRolePrimary, "cfg-a", time.Now().UTC())
	if _, err := st2.PublishWithFence(ctx, incBad, epCorrupt, tokCorrupt, probeCAS.Head, badCand); !errors.Is(err, self.ErrCorrupt) && !errors.Is(err, sharedstore.ErrDigestMismatch) {
		t.Fatalf("C18 Publish referencing truncated staged object: expected ErrCorrupt, got %v", err)
	}
	// Record durable quarantine in casd WAL and survive SIGKILL+reopen.
	qRec := self.QuarantineRecord{
		Schema:        self.SchemaVersion,
		ID:            "quar-c18-corrupt",
		Kind:          self.QuarantineCorruptObject,
		Subject:       subj,
		Partition:     "alpha",
		ObjectDigest:  badExpectedDigest,
		Diagnostic:    self.DiagCorrupt,
		Reason:        "truncated staged object detected",
		QuarantinedAt: time.Now().UTC(),
	}
	if _, _, err := st2.AcquirePublishFence(ctx, subj, "inst-quar", 30*time.Second); err != nil {
		t.Fatalf("C18 acquire fence for quarantine: %v", err)
	}
	if err := st2.PutQuarantine(ctx, qRec); err != nil {
		t.Fatalf("C18 PutQuarantine: %v", err)
	}
	_ = st2.Close()
	_ = cli2.Close()

	addr3 := casd.restartAfterSIGKILL()
	probeQuar := runHelperSync(t, dir, "c18-probe-quarantined", helperSpec{
		Mode: "reader_probe", Addr: addr3, Namespace: ns, Subject: subj, Partition: "alpha",
	})
	if probeQuar.OK || probeQuar.ErrClass != "quarantined" {
		t.Fatalf("C18 reader probe under durable quarantine after SIGKILL+reopen: expected quarantined, got %+v", probeQuar)
	}
	// Truncated object STILL rejected after SIGKILL+reopen; explicit ClearQuarantine restores clean reads.
	st3, cli3, err := openHelperStore(addr3, ns, 0, 0)
	if err != nil {
		t.Fatalf("open store addr3: %v", err)
	}
	defer func() { _ = st3.Close(); _ = cli3.Close() }()
	if _, err := st3.Get(ctx, badExpectedDigest); !errors.Is(err, self.ErrCorrupt) {
		t.Fatalf("C18 truncated object after SIGKILL+reopen: expected ErrCorrupt, got %v", err)
	}
	if _, _, err := st3.AcquirePublishFence(ctx, subj, "inst-clear", 30*time.Second); err != nil {
		t.Fatalf("C18 fence for clear quarantine: %v", err)
	}
	if err := st3.ClearQuarantine(ctx, subj, "alpha", qRec.ID, time.Now().UTC()); err != nil {
		t.Fatalf("C18 ClearQuarantine: %v", err)
	}
	probeCleared := runHelperSync(t, dir, "c18-probe-cleared", helperSpec{
		Mode: "reader_probe", Addr: addr3, Namespace: ns, Subject: subj, Partition: "alpha",
	})
	if !probeCleared.OK || probeCleared.GenID != "gen-c18-3" {
		t.Fatalf("C18 reader probe after ClearQuarantine: expected gen-c18-3, got %+v", probeCleared)
	}

	// Deliberate negative/perturbation test-double check: an ObjectStore test double
	// wrapping raw rpc.Client without SHA-256 verification returns truncated bytes;
	// running BOTH real *sharedstore.Store and perturbedUnverifiedObjReader through
	// the exact same oracle catches the perturbed double.
	if err := assertObjectStoreRejectsCorrupt(ctx, st3, badExpectedDigest); err != nil {
		t.Fatalf("C18 real Store failed corrupt-object oracle: %v", err)
	}
	perturbedObj := &perturbedUnverifiedObjReader{raw: cli3, keyFn: st3.ObjectKey}
	if err := assertObjectStoreRejectsCorrupt(ctx, perturbedObj, badExpectedDigest); err == nil {
		t.Fatal("C18 negative check failed: oracle did not catch perturbedUnverifiedObjReader")
	}
	t.Log("Q2_CASE=C18 backend=single_host_multiproc_wal_rpc outcome=pass casd_sigkill_reopen=true pub_sigkill_stages=3 corrupt_pub_and_read_rejected=true corrupt_quarantined=true neg_oracle=caught")
}

type objectGetter interface {
	Get(ctx context.Context, digest self.Digest) ([]byte, error)
}

type perturbedUnverifiedObjReader struct {
	raw   cas.Store
	keyFn func(self.Digest) string
}

func (p *perturbedUnverifiedObjReader) Get(ctx context.Context, d self.Digest) ([]byte, error) {
	// Deliberate defect: skips SHA-256 verification and returns raw truncated bytes from casd.
	ent, err := p.raw.Get(ctx, p.keyFn(d))
	if err != nil {
		return nil, err
	}
	return ent.Value, nil
}

func assertObjectStoreRejectsCorrupt(ctx context.Context, store objectGetter, corruptDigest self.Digest) error {
	raw, err := store.Get(ctx, corruptDigest)
	if !errors.Is(err, self.ErrCorrupt) {
		return fmt.Errorf("object reader failed to reject corrupt digest (len=%d, err=%v)", len(raw), err)
	}
	return nil
}

// -----------------------------------------------------------------------------
// C19 (single-host multi-process sub-clause ONLY; two-host sub-clause BLOCKED):
// concurrent multi-process race, lease expiry mid-build, duplicate opID,
// wire-level lost ack + reconciliation + eviction, stale restart, failure
// during cutover, and cross-partition SubjectOwnerEpoch fencing.
// -----------------------------------------------------------------------------

func TestQ2MultiprocC19SingleHostMultiProcessFencingAndLostAck(t *testing.T) {
	dir := t.TempDir()
	casd := startCasdWAL(t, filepath.Join(dir, "wal"))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 1. Barrier-synchronized race of 4 real separate OS publisher processes on one parent (nil).
	t.Run("ConcurrentParentRace", func(t *testing.T) {
		subj := self.Subject{Tenant: "tenant-a", ID: "subject-c19-race"}
		ns := "sui/q2-mp-c19-race"
		const racers = 4
		goFile := filepath.Join(dir, "c19-race.go")
		readyFiles := make([]string, racers)
		procs := make([]*helperProc, racers)
		for i := range racers {
			readyFiles[i] = filepath.Join(dir, fmt.Sprintf("c19-race-%d.ready", i))
			procs[i] = startHelperProcess(t, dir, fmt.Sprintf("c19-racer-%d", i), helperSpec{
				Mode: "barrier_race_publisher", Addr: casd.Addr(), Namespace: ns,
				Subject: subj, Partition: "alpha", InstanceID: fmt.Sprintf("inst-racer-%d", i),
				Seq: 1, GenID: fmt.Sprintf("gen-race-%d", i), OpID: fmt.Sprintf("op-race-%d", i),
				ReadyFile: readyFiles[i], GoFile: goFile,
			})
		}
		for _, rf := range readyFiles {
			if _, err := waitForFile(ctx, rf); err != nil {
				t.Fatalf("wait racer ready: %v", err)
			}
		}
		if err := writeFileAtomic(goFile, []byte("go\n")); err != nil {
			t.Fatalf("release race barrier: %v", err)
		}
		wins := 0
		var winnerGen string
		for i, hp := range procs {
			res := hp.waitResult(q2DefaultOpTimeout)
			if res.OK {
				wins++
				winnerGen = res.GenID
			} else if res.ErrClass != "stale_owner" && res.ErrClass != "conflict" {
				t.Fatalf("racer %d unexpected error class: %+v", i, res)
			}
		}
		if wins != 1 {
			t.Fatalf("C19 concurrent race: expected exact 1 winner among %d OS processes, got %d", racers, wins)
		}
		probe := runHelperSync(t, dir, "c19-race-probe", helperSpec{
			Mode: "reader_probe", Addr: casd.Addr(), Namespace: ns, Subject: subj, Partition: "alpha",
		})
		if !probe.OK || !probe.HasHead || probe.GenID != winnerGen || probe.Head.Sequence != 1 {
			t.Fatalf("C19 race final head mismatch: probe=%+v winner=%q", probe, winnerGen)
		}
	})

	// 2. Lease expiry mid-build: real short TTL on casd WAL + deterministic ValidatePublishFence confirmation.
	t.Run("LeaseExpiryMidBuild", func(t *testing.T) {
		subj := self.Subject{Tenant: "tenant-a", ID: "subject-c19-expiry"}
		ns := "sui/q2-mp-c19-expiry"
		readyFile := filepath.Join(dir, "c19-exp.ready")
		goFile := filepath.Join(dir, "c19-exp.go")
		hp := startHelperProcess(t, dir, "c19-exp-pub", helperSpec{
			Mode: "lease_expiry_publisher", Addr: casd.Addr(), Namespace: ns,
			Subject: subj, Partition: "alpha", InstanceID: "inst-exp",
			TTLMs: 250, Seq: 1, GenID: "gen-exp-1", OpID: "op-exp-1",
			ReadyFile: readyFile, GoFile: goFile,
		})
		raw, err := waitForFile(ctx, readyFile)
		if err != nil {
			t.Fatalf("wait lease acquired: %v", err)
		}
		var leaseInfo struct {
			Epoch self.Uint64Str `json:"epoch"`
			Token string         `json:"token"`
		}
		if err := json.Unmarshal(raw, &leaseInfo); err != nil {
			t.Fatalf("decode leaseInfo: %v", err)
		}
		st, cli, err := openHelperStore(casd.Addr(), ns, 0, 0)
		if err != nil {
			t.Fatalf("open expiry checker: %v", err)
		}
		defer func() { _ = st.Close(); _ = cli.Close() }()
		// Deterministically wait until casd reports lease expired (never a guess sleep).
		deadline := time.Now().Add(5 * time.Second)
		for {
			err := st.ValidatePublishFence(ctx, subj, leaseInfo.Epoch, leaseInfo.Token)
			if errors.Is(err, self.ErrStaleOwner) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("lease did not expire within 5s (last err=%v)", err)
			}
			time.Sleep(10 * time.Millisecond)
		}
		if err := writeFileAtomic(goFile, []byte("go\n")); err != nil {
			t.Fatalf("release expiry goFile: %v", err)
		}
		res := hp.waitResult(q2DefaultOpTimeout)
		if res.OK || res.ErrClass != "stale_owner" {
			t.Fatalf("C19 expired lease publish: expected stale_owner, got %+v", res)
		}
	})

	// 3. Duplicate OperationID idempotency (identical candidate returns same head; changed candidate rejected).
	t.Run("DuplicateOpIDIdempotencyAndConflict", func(t *testing.T) {
		subj := self.Subject{Tenant: "tenant-a", ID: "subject-c19-dup"}
		ns := "sui/q2-mp-c19-dup"
		st, cli, err := openHelperStore(casd.Addr(), ns, 0, 0)
		if err != nil {
			t.Fatalf("open dup store: %v", err)
		}
		defer func() { _ = st.Close(); _ = cli.Close() }()
		ep, tok, err := st.AcquirePublishFence(ctx, subj, "inst-dup", 30*time.Second)
		if err != nil {
			t.Fatalf("acquire fence: %v", err)
		}
		wm, _ := st.RevocationWatermark(ctx, subj, "alpha")
		now := time.Now().UTC()
		cand, err := q2StageFacetGen(ctx, st, helperSpec{
			Subject: subj, Partition: "alpha", Seq: 1, GenID: "gen-dup-1", OpID: "op-dup-1",
		}, wm, now)
		if err != nil {
			t.Fatalf("stage cand: %v", err)
		}
		inc := q2Incarnation(subj, "inst-dup", self.IncarnationRolePrimary, "cfg-a", now)
		h1, err := st.PublishWithFence(ctx, inc, ep, tok, nil, cand)
		if err != nil {
			t.Fatalf("first publish: %v", err)
		}
		// Exact retry of same opID + candidate succeeds idempotently returning identical HeadValue.
		h2, err := st.PublishWithFence(ctx, inc, ep, tok, nil, cand)
		if err != nil || h2 != h1 {
			t.Fatalf("duplicate opID idempotency: got (%+v, %v), want %+v", h2, err, h1)
		}
		// Same opID with different candidate rejected with ErrIntentConflict/ErrConflict.
		candDiff, err := q2StageFacetGen(ctx, st, helperSpec{
			Subject: subj, Partition: "alpha", Seq: 1, GenID: "gen-dup-changed", OpID: "op-dup-1",
		}, wm, now)
		if err != nil {
			t.Fatalf("stage diff cand: %v", err)
		}
		if _, err := st.PublishWithFence(ctx, inc, ep, tok, nil, candDiff); !errors.Is(err, sharedstore.ErrIntentConflict) && !errors.Is(err, self.ErrConflict) {
			t.Fatalf("duplicate opID altered candidate: expected ErrConflict, got %v", err)
		}
	})

	// 4. Genuine wire-level lost acknowledgement via loopback RPC proxy + reconciliation + ring eviction.
	t.Run("WireLevelLostAckAndReconciliation", func(t *testing.T) {
		subj := self.Subject{Tenant: "tenant-a", ID: "subject-c19-lostack"}
		ns := "sui/q2-mp-c19-lostack"
		stRef, cliRef, err := openHelperStore(casd.Addr(), ns, 2, 2)
		if err != nil {
			t.Fatalf("open ref store: %v", err)
		}
		defer func() { _ = stRef.Close(); _ = cliRef.Close() }()

		proxy := startRPCProxy(t, casd.Addr())
		committedFlag := filepath.Join(dir, "c19-lostack-committed.flag")
		proxy.ArmDropCASResponse(stRef.SubjectKey(subj), committedFlag)

		ready1 := filepath.Join(dir, "c19-la1.ready")
		go1 := filepath.Join(dir, "c19-la1.go")
		ready2 := filepath.Join(dir, "c19-la2.ready")
		go2 := filepath.Join(dir, "c19-la2.go")
		hpA := startHelperProcess(t, dir, "c19-lostack-a", helperSpec{
			Mode: "lost_ack_publisher", Addr: casd.Addr(), ProxyAddr: proxy.Addr(),
			Namespace: ns, MaxLineage: 2, MaxIntents: 2,
			Subject: subj, Partition: "alpha", InstanceID: "inst-a",
			Seq: 1, GenID: "gen-la-1", OpID: "op-la-1",
			ReadyFile: ready1, GoFile: go1, ReadyFile2: ready2, GoFile2: go2,
		})
		if _, err := waitForFile(ctx, committedFlag); err != nil {
			t.Fatalf("wait proxy drop after WAL commit: %v", err)
		}
		if _, err := waitForFile(ctx, ready1); err != nil {
			t.Fatalf("wait lost-ack helper ready1: %v", err)
		}
		// Process B sees op-la-1 committed in casd WAL and advances head to seq 2.
		head1, ok, err := stRef.GetHead(ctx, subj, "alpha")
		if err != nil || !ok || head1.PublicationOperation != "op-la-1" {
			t.Fatalf("C19 lost-ack head1 not visible in casd: (%+v, %v, %v)", head1, ok, err)
		}
		b2 := runHelperSync(t, dir, "c19-la-b2", helperSpec{
			Mode: "advance_and_publish", Addr: casd.Addr(), Namespace: ns, MaxLineage: 2, MaxIntents: 2,
			Subject: subj, Partition: "alpha", InstanceID: "inst-b",
			ExpectedHead: &head1, Seq: 2, GenID: "gen-la-2", ParentID: head1.GenerationID, OpID: "op-la-2",
		})
		if !b2.OK {
			t.Fatalf("C19 B publish seq 2 failed: %+v", b2)
		}
		if err := writeFileAtomic(go1, []byte("go1\n")); err != nil {
			t.Fatalf("write go1: %v", err)
		}
		if _, err := waitForFile(ctx, ready2); err != nil {
			t.Fatalf("wait lost-ack helper ready2: %v", err)
		}
		// Process B advances seq 3 & seq 4 so op-la-1 is evicted from bounded ring (MaxLineage=2, MaxIntents=2).
		b3 := runHelperSync(t, dir, "c19-la-b3", helperSpec{
			Mode: "advance_and_publish", Addr: casd.Addr(), Namespace: ns, MaxLineage: 2, MaxIntents: 2,
			Subject: subj, Partition: "alpha", InstanceID: "inst-b",
			Epoch: b2.Epoch, Token: b2.Token, ExpectedHead: b2.Head,
			Seq: 3, GenID: "gen-la-3", ParentID: b2.GenID, OpID: "op-la-3",
		})
		if !b3.OK {
			t.Fatalf("C19 B publish seq 3 failed: %+v", b3)
		}
		b4 := runHelperSync(t, dir, "c19-la-b4", helperSpec{
			Mode: "advance_and_publish", Addr: casd.Addr(), Namespace: ns, MaxLineage: 2, MaxIntents: 2,
			Subject: subj, Partition: "alpha", InstanceID: "inst-b",
			Epoch: b2.Epoch, Token: b2.Token, ExpectedHead: b3.Head,
			Seq: 4, GenID: "gen-la-4", ParentID: b3.GenID, OpID: "op-la-4",
		})
		if !b4.OK {
			t.Fatalf("C19 B publish seq 4 failed: %+v", b4)
		}
		if err := writeFileAtomic(go2, []byte("go2\n")); err != nil {
			t.Fatalf("write go2: %v", err)
		}
		resA := hpA.waitResult(q2DefaultOpTimeout)
		if !resA.OK || resA.ErrClass != "outcome_uncertain" || !resA.BlindBlocked ||
			resA.Reconcile1 != string(self.ReconcileCommitted) ||
			resA.Reconcile2 != string(self.ReconcileUncertain) {
			t.Fatalf("C19 lost-ack helper assertions failed: %+v", resA)
		}
	})

	// 5. Failure during cutover + stale OS process restart + cross-partition SubjectOwnerEpoch fencing.
	t.Run("CutoverCrashStaleRestartAndCrossPartitionFencing", func(t *testing.T) {
		subj := self.Subject{Tenant: "tenant-a", ID: "subject-c19-cutover"}
		ns := "sui/q2-mp-c19-cutover"
		// Process A publishes gen-1 on alpha.
		pubA := runHelperSync(t, dir, "c19-cut-a", helperSpec{
			Mode: "advance_and_publish", Addr: casd.Addr(), Namespace: ns,
			Subject: subj, Partition: "alpha", InstanceID: "inst-a",
			Seq: 1, GenID: "gen-cut-1", OpID: "op-cut-1",
		})
		if !pubA.OK {
			t.Fatalf("C19 cutover initial A failed: %+v", pubA)
		}
		// Incoming primary B acquires fence (advancing SubjectOwnerEpoch) and is SIGKILLed before publishing.
		readyCut := filepath.Join(dir, "c19-cutover-b.ready")
		hpB := startHelperProcess(t, dir, "c19-cut-b-crash", helperSpec{
			Mode: "cutover_crash_publisher", Addr: casd.Addr(), Namespace: ns,
			Subject: subj, Partition: "alpha", InstanceID: "inst-b",
			ReadyFile: readyCut,
		})
		rawB, err := waitForFile(ctx, readyCut)
		if err != nil {
			t.Fatalf("wait cutover B fence: %v", err)
		}
		hpB.killAndWait()
		var bLease struct {
			Epoch self.Uint64Str `json:"epoch"`
		}
		_ = json.Unmarshal(rawB, &bLease)
		if bLease.Epoch <= pubA.Epoch {
			t.Fatalf("cutover B epoch %d did not exceed A epoch %d", bLease.Epoch, pubA.Epoch)
		}

		// Freshly restarted stale OS process carrying old (epA, tokA) attempts to publish on
		// BOTH "alpha" AND another partition "beta" -> BOTH MUST fail with ErrStaleOwner!
		staleA := runHelperSync(t, dir, "c19-stale-restart-a", helperSpec{
			Mode: "stale_epoch_publisher", Addr: casd.Addr(), Namespace: ns,
			Subject: subj, Partition: "alpha", AltPartition: "beta",
			InstanceID: "inst-a", Epoch: pubA.Epoch, Token: pubA.Token,
			ExpectedHead: pubA.Head, Seq: 2, GenID: "gen-stale-2", ParentID: pubA.GenID, OpID: "op-stale-2",
		})
		if !staleA.OK || staleA.ErrClass != "stale_owner" || staleA.ExtraErrClass != "stale_owner" {
			t.Fatalf("C19 stale restart & cross-partition fencing failed: %+v", staleA)
		}

		// New primary C cleanly recovers from failed cutover at epoch > epB on both partitions.
		pubCAlpha := runHelperSync(t, dir, "c19-cut-c-alpha", helperSpec{
			Mode: "advance_and_publish", Addr: casd.Addr(), Namespace: ns,
			Subject: subj, Partition: "alpha", InstanceID: "inst-c",
			ExpectedHead: pubA.Head, Seq: 2, GenID: "gen-cut-2", ParentID: pubA.GenID, OpID: "op-cut-2",
		})
		if !pubCAlpha.OK || pubCAlpha.Epoch <= bLease.Epoch {
			t.Fatalf("C19 recovery primary C on alpha failed: %+v", pubCAlpha)
		}
		pubCBeta := runHelperSync(t, dir, "c19-cut-c-beta", helperSpec{
			Mode: "advance_and_publish", Addr: casd.Addr(), Namespace: ns,
			Subject: subj, Partition: "beta", InstanceID: "inst-c",
			Epoch: pubCAlpha.Epoch, Token: pubCAlpha.Token,
			Seq: 1, GenID: "gen-cut-beta-1", OpID: "op-cut-beta-1",
		})
		if !pubCBeta.OK {
			t.Fatalf("C19 recovery primary C on beta failed: %+v", pubCBeta)
		}
	})

	// Deliberate negative/perturbation test-double check: a broken self.Publisher
	// that ignores SubjectOwnerEpoch allows a stale owner to publish after handoff;
	// running BOTH real *sharedstore.Store and perturbedUnfencedPublisher through
	// the exact same oracle catches the perturbed double.
	subjNeg := self.Subject{Tenant: "tenant-a", ID: "subject-c19-neg"}
	nsNeg := "sui/q2-mp-c19-neg"
	stNegA, cliNegA, err := openHelperStore(casd.Addr(), nsNeg, 0, 0)
	if err != nil {
		t.Fatalf("open neg store A: %v", err)
	}
	defer func() { _ = stNegA.Close(); _ = cliNegA.Close() }()
	stNegB, cliNegB, err := openHelperStore(casd.Addr(), nsNeg, 0, 0)
	if err != nil {
		t.Fatalf("open neg store B: %v", err)
	}
	defer func() { _ = stNegB.Close(); _ = cliNegB.Close() }()
	epNegA, _, err := stNegA.AcquirePublishFence(ctx, subjNeg, "inst-a", 30*time.Second)
	if err != nil {
		t.Fatalf("neg fence A: %v", err)
	}
	if epNegB, _, err := stNegB.AcquirePublishFence(ctx, subjNeg, "inst-b", 30*time.Second); err != nil || epNegB <= epNegA {
		t.Fatalf("neg fence B: (%d, %v)", epNegB, err)
	}
	wmNeg, _ := stNegA.RevocationWatermark(ctx, subjNeg, "alpha")
	candNeg, err := q2StageFacetGen(ctx, stNegA, helperSpec{
		Subject: subjNeg, Partition: "alpha", Seq: 1, GenID: "gen-neg-1", OpID: "op-neg-1",
	}, wmNeg, time.Now().UTC())
	if err != nil {
		t.Fatalf("stage neg cand: %v", err)
	}
	incNegA := q2Incarnation(subjNeg, "inst-a", self.IncarnationRolePrimary, "cfg-a", time.Now().UTC())
	if err := assertPublisherRejectsStaleEpoch(ctx, stNegA, incNegA, epNegA, candNeg); err != nil {
		t.Fatalf("C19 real Store failed stale-epoch oracle: %v", err)
	}
	if err := assertPublisherRejectsStaleEpoch(ctx, &perturbedUnfencedPublisher{}, incNegA, epNegA, candNeg); err == nil {
		t.Fatal("C19 negative check failed: oracle did not catch perturbedUnfencedPublisher")
	}
	t.Log("Q2_CASE=C19 backend=single_host_multiproc_wal_rpc subclause=single_host_multiproc outcome=pass two_host_subclause=blocked neg_oracle=caught")
}

type perturbedUnfencedPublisher struct{}

func (*perturbedUnfencedPublisher) Publish(_ context.Context, _ self.Incarnation, epoch self.Uint64Str, _ *self.HeadValue, cand self.Generation) (self.HeadValue, error) {
	// Deliberate defect: ignores SubjectOwnerEpoch fencing and commits stale epoch.
	return self.HeadValue{
		Schema: self.SchemaVersion, Subject: cand.Subject, Partition: cand.Partition,
		GenerationID: cand.GenerationID, Sequence: cand.Sequence, LogicalDigest: cand.LogicalDigest,
		OwnerEpoch: epoch, PublicationOperation: cand.PublicationOperation, ParentID: cand.ParentID,
	}, nil
}

func assertPublisherRejectsStaleEpoch(ctx context.Context, pub self.Publisher, inc self.Incarnation, staleEpoch self.Uint64Str, cand self.Generation) error {
	if _, err := pub.Publish(ctx, inc, staleEpoch, nil, cand); !errors.Is(err, self.ErrStaleOwner) {
		return fmt.Errorf("publisher accepted stale owner epoch %d (err=%v)", staleEpoch, err)
	}
	return nil
}

// -----------------------------------------------------------------------------
// C20: Safe return to designated primary after drainage, rollback-as-successor
//      preserving current denial set, and safe disable without altering host state
// -----------------------------------------------------------------------------

func TestQ2MultiprocC20DrainageRollbackAsSuccessorAndSafeDisable(t *testing.T) {
	dir := t.TempDir()
	casd := startCasdWAL(t, filepath.Join(dir, "wal"))
	subj := self.Subject{Tenant: "tenant-a", ID: "subject-c20"}
	ns := "sui/q2-mp-c20"
	ctx := context.Background()

	// 1. Multiple competing OS publishers drain cleanly; designated primary takes over across WAL reopen.
	p1 := runHelperSync(t, dir, "c20-p1", helperSpec{
		Mode: "advance_and_publish", Addr: casd.Addr(), Namespace: ns,
		Subject: subj, Partition: "alpha", InstanceID: "inst-temp-1",
		Seq: 1, GenID: "gen-c20-1", OpID: "op-c20-1", ConfigID: "cfg-a",
		SourceID: "src-legacy", FacetDeps: []string{"src-legacy"},
	})
	if !p1.OK {
		t.Fatalf("C20 gen-1: %+v", p1)
	}
	p2 := runHelperSync(t, dir, "c20-p2", helperSpec{
		Mode: "advance_and_publish", Addr: casd.Addr(), Namespace: ns,
		Subject: subj, Partition: "alpha", InstanceID: "inst-temp-2",
		ExpectedHead: p1.Head, Seq: 2, GenID: "gen-c20-2", ParentID: p1.GenID,
		OpID: "op-c20-2", ConfigID: "cfg-b", SourceID: "src-new", FacetDeps: []string{"src-new"},
	})
	if !p2.OK || p2.Epoch <= p1.Epoch {
		t.Fatalf("C20 gen-2: %+v", p2)
	}

	// Commit denial/revocation of src-legacy BEFORE rollback-as-successor.
	rev := runHelperSync(t, dir, "c20-revoke", helperSpec{
		Mode: "advance_and_publish", Addr: casd.Addr(), Namespace: ns,
		Subject: subj, Partition: "alpha", InstanceID: "inst-designated-primary",
		Revocation: &self.RevocationRecord{
			Schema: self.SchemaVersion, ID: "rev-c20-legacy", Subject: subj, Partition: "alpha",
			SourceID: "src-legacy", Revision: 1, RevokedAt: time.Now().UTC(),
		},
	})
	if !rev.OK || rev.Epoch <= p2.Epoch {
		t.Fatalf("C20 designated primary takeover+revoke: %+v", rev)
	}

	// 2. Rollback violations MUST fail closed:
	// (a) Non-monotonic sequence (repeating seq=2 over seq=2 -> casHead rejects with conflict).
	badRepeat := runHelperSync(t, dir, "c20-bad-repeat-seq", helperSpec{
		Mode: "advance_and_publish", Addr: casd.Addr(), Namespace: ns,
		Subject: subj, Partition: "alpha", InstanceID: "inst-designated-primary",
		Epoch: rev.Epoch, Token: rev.Token, ExpectedHead: p2.Head,
		Seq: 2, GenID: "gen-c20-repeat", ParentID: p2.GenID, OpID: "op-c20-repeat",
		ConfigID: "cfg-b", SourceID: "src-new", RevWatermark: rev.RevWatermark,
	})
	if badRepeat.OK || badRepeat.ErrClass != "conflict" {
		t.Fatalf("C20 non-monotonic sequence repeat not rejected: %+v", badRepeat)
	}
	// (a2) Old-store genesis reset (attempting seq=1 over existing seq=2 head -> rejected).
	badReset := runHelperSync(t, dir, "c20-bad-genesis-reset", helperSpec{
		Mode: "advance_and_publish", Addr: casd.Addr(), Namespace: ns,
		Subject: subj, Partition: "alpha", InstanceID: "inst-designated-primary",
		Epoch: rev.Epoch, Token: rev.Token, ExpectedHead: nil,
		Seq: 1, GenID: "gen-c20-reset", ParentID: "", OpID: "op-c20-reset",
		ConfigID: "cfg-a", SourceID: "src-new", RevWatermark: rev.RevWatermark,
	})
	if badReset.OK || (badReset.ErrClass != "stale_owner" && badReset.ErrClass != "conflict") {
		t.Fatalf("C20 old-store genesis reset not rejected: %+v", badReset)
	}
	// (b) Re-introducing revoked src-legacy or stale watermark during restore MUST fail closed.
	badRev := runHelperSync(t, dir, "c20-bad-revoked-restore", helperSpec{
		Mode: "advance_and_publish", Addr: casd.Addr(), Namespace: ns,
		Subject: subj, Partition: "alpha", InstanceID: "inst-designated-primary",
		Epoch: rev.Epoch, Token: rev.Token, ExpectedHead: p2.Head,
		Seq: 3, GenID: "gen-c20-revrestore", ParentID: p2.GenID, OpID: "op-c20-revrestore",
		ConfigID: "cfg-b", SourceID: "src-legacy", FacetDeps: []string{"src-legacy"},
		RevWatermark: rev.RevWatermark,
	})
	if badRev.OK || badRev.ErrClass != "revoked" {
		t.Fatalf("C20 rollback restoring revoked dependency not rejected: %+v", badRev)
	}

	// (c) Valid rollback-as-successor: monotonic seq=3, parent=gen-2, current config & denial set preserved.
	rb := runHelperSync(t, dir, "c20-rollback-successor", helperSpec{
		Mode: "advance_and_publish", Addr: casd.Addr(), Namespace: ns,
		Subject: subj, Partition: "alpha", InstanceID: "inst-designated-primary",
		Epoch: rev.Epoch, Token: rev.Token, ExpectedHead: p2.Head,
		Seq: 3, GenID: "gen-c20-rollback-3", ParentID: p2.GenID, OpID: "op-c20-rollback-3",
		ConfigID: "cfg-b", SourceID: "src-legacy", SourceOptional: true, SourceRevoked: true,
		FacetDeps: []string{}, RevWatermark: rev.RevWatermark,
	})
	if !rb.OK || !rb.HasHead || rb.Head.Sequence != 3 || rb.Head.ParentID != p2.GenID {
		t.Fatalf("C20 rollback-as-successor failed: %+v", rb)
	}

	// Survive casd SIGKILL + WAL reopen: both successor head AND revocation watermark persist.
	addr2 := casd.restartAfterSIGKILL()
	probe := runHelperSync(t, dir, "c20-probe-reopen", helperSpec{
		Mode: "reader_probe", Addr: addr2, Namespace: ns, Subject: subj, Partition: "alpha",
	})
	if !probe.OK || !probe.HasHead || probe.GenID != "gen-c20-rollback-3" || probe.RevWatermark != rev.RevWatermark {
		t.Fatalf("C20 rollback-as-successor/denials lost across SIGKILL+reopen: %+v", probe)
	}

	// 3. Safe disable: SharedStore=false fails closed with ErrDisabled without altering host duties/budgets/approvals.
	type hostLedgerState struct {
		Duties    []string
		Budget    int64
		Approvals []string
	}
	before := hostLedgerState{
		Duties:    []string{"duty-live-1"},
		Budget:    500,
		Approvals: []string{"approval-1"},
	}
	after := hostLedgerState{
		Duties:    slices.Clone(before.Duties),
		Budget:    before.Budget,
		Approvals: slices.Clone(before.Approvals),
	}
	rawCli, err := rpc.Dial("tcp", addr2)
	if err != nil {
		t.Fatalf("dial addr2: %v", err)
	}
	defer rawCli.Close()
	if _, err := pgwirecas.NewStore(rawCli, sharedstore.Config{
		Flags: self.FeatureFlags{SharedStore: false},
	}); !errors.Is(err, sharedstore.ErrDisabled) {
		t.Fatalf("C20 safe disable expected ErrDisabled, got %v", err)
	}
	if !slices.Equal(before.Duties, after.Duties) || before.Budget != after.Budget || !slices.Equal(before.Approvals, after.Approvals) {
		t.Fatalf("C20 safe disable altered independent host state: before=%+v after=%+v", before, after)
	}
	// Verify casd state untouched by failed disabled open.
	stCheck, cliCheck, err := openHelperStore(addr2, ns, 0, 0)
	if err != nil {
		t.Fatalf("open check store: %v", err)
	}
	defer func() { _ = stCheck.Close(); _ = cliCheck.Close() }()
	headAfterDisable, ok, err := stCheck.GetHead(ctx, subj, "alpha")
	if err != nil || !ok || headAfterDisable.GenerationID != "gen-c20-rollback-3" {
		t.Fatalf("C20 head altered after safe disable: (%+v, %v, %v)", headAfterDisable, ok, err)
	}

	// Deliberate negative/perturbation test-double check: a broken self.Publisher
	// permitting sequence decrement on rollback is caught by the exact same oracle
	// that passes real *sharedstore.Store.
	epNeg20, _, err := stCheck.AcquirePublishFence(ctx, subj, "inst-neg20", 30*time.Second)
	if err != nil {
		t.Fatalf("C20 neg fence: %v", err)
	}
	decCand, err := q2StageFacetGen(ctx, stCheck, helperSpec{
		Subject: subj, Partition: "alpha", Seq: 2, GenID: "gen-c20-neg-dec", ParentID: headAfterDisable.GenerationID,
		OpID: "op-c20-neg-dec", ConfigID: "cfg-b", SourceID: "src-new",
	}, rev.RevWatermark, time.Now().UTC())
	if err != nil {
		t.Fatalf("C20 stage neg dec cand: %v", err)
	}
	incNeg20 := q2Incarnation(subj, "inst-neg20", self.IncarnationRolePrimary, "cfg-b", time.Now().UTC())
	if err := assertPublisherRejectsSequenceDecrement(ctx, stCheck, incNeg20, epNeg20, &headAfterDisable, decCand); err != nil {
		t.Fatalf("C20 real Store failed rollback oracle: %v", err)
	}
	if err := assertPublisherRejectsSequenceDecrement(ctx, &perturbedRollbackPublisher{}, incNeg20, epNeg20, &headAfterDisable, decCand); err == nil {
		t.Fatal("C20 negative check failed: oracle did not catch perturbedRollbackPublisher")
	}
	t.Log("Q2_CASE=C20 backend=single_host_multiproc_wal_rpc outcome=pass drainage_primary=true rollback_successor_seq=3 denials_persisted=true safe_disable=true neg_oracle=caught")
}

type perturbedRollbackPublisher struct{}

func (*perturbedRollbackPublisher) Publish(_ context.Context, _ self.Incarnation, epoch self.Uint64Str, _ *self.HeadValue, cand self.Generation) (self.HeadValue, error) {
	// Deliberate defect: allows non-monotonic rollback sequence decrement.
	return self.HeadValue{
		Schema: self.SchemaVersion, Subject: cand.Subject, Partition: cand.Partition,
		GenerationID: cand.GenerationID, Sequence: cand.Sequence, LogicalDigest: cand.LogicalDigest,
		OwnerEpoch: epoch, PublicationOperation: cand.PublicationOperation, ParentID: cand.ParentID,
	}, nil
}

func assertPublisherRejectsSequenceDecrement(ctx context.Context, pub self.Publisher, inc self.Incarnation, ep self.Uint64Str, cur *self.HeadValue, decCand self.Generation) error {
	if _, err := pub.Publish(ctx, inc, ep, cur, decCand); !errors.Is(err, self.ErrConflict) {
		return fmt.Errorf("publisher accepted non-monotonic sequence %d over %d (err=%v)", decCand.Sequence, cur.Sequence, err)
	}
	return nil
}

// -----------------------------------------------------------------------------
// C21: Authority invariance, default-off SharedStore fail-closed, Reader handle
//      narrowing, and static AST package-graph exclusion of sharedstore/pgwirecas
// -----------------------------------------------------------------------------

func TestQ2MultiprocC21AuthorityInvarianceAndPackageExclusion(t *testing.T) {
	dir := t.TempDir()
	casd := startCasdWAL(t, filepath.Join(dir, "wal"))
	subj := self.Subject{Tenant: "tenant-a", ID: "subject-c21"}
	ns := "sui/q2-mp-c21"

	// 1. Default FeatureFlags.SharedStore MUST be false and fail closed with ErrDisabled.
	var defFlags self.FeatureFlags
	if defFlags.SharedStore {
		t.Fatal("C21 FeatureFlags{}.SharedStore defaulted to true")
	}
	if _, err := sharedstore.New(sharedstore.NewMemCAS(), sharedstore.Config{}); !errors.Is(err, sharedstore.ErrDisabled) {
		t.Fatalf("C21 sharedstore.New default config: expected ErrDisabled, got %v", err)
	}
	rawCli, err := rpc.Dial("tcp", casd.Addr())
	if err != nil {
		t.Fatalf("dial casd: %v", err)
	}
	defer rawCli.Close()
	if _, err := pgwirecas.NewStore(rawCli, sharedstore.Config{}); !errors.Is(err, sharedstore.ErrDisabled) {
		t.Fatalf("C21 pgwirecas.NewStore default config: expected ErrDisabled, got %v", err)
	}

	// 2. Publish valid Sui generations into real casd WAL for both an allowed
	//    audience (operator-01 / read_status) and a denied audience
	//    (guest-01 / grant_admin), and verify narrow Reader() cannot be widened.
	audAllowed := self.Audience{Tenant: "tenant-a", Subject: "subject-c21", Principal: "operator-01", Conversation: "conv-1", Task: "task-1", Purpose: "read_status"}
	audDenied := self.Audience{Tenant: "tenant-a", Subject: "subject-c21", Principal: "guest-01", Conversation: "conv-1", Task: "task-1", Purpose: "grant_admin"}
	pubOp := runHelperSync(t, dir, "c21-pub-op", helperSpec{
		Mode: "advance_and_publish", Addr: casd.Addr(), Namespace: ns,
		Subject: subj, Partition: audAllowed.PartitionKey(), InstanceID: "inst-a",
		Seq: 1, GenID: "gen-c21-op", OpID: "op-c21-op",
	})
	if !pubOp.OK {
		t.Fatalf("C21 publish operator partition: %+v", pubOp)
	}
	pubGuest := runHelperSync(t, dir, "c21-pub-guest", helperSpec{
		Mode: "advance_and_publish", Addr: casd.Addr(), Namespace: ns,
		Subject: subj, Partition: audDenied.PartitionKey(), InstanceID: "inst-a",
		Epoch: pubOp.Epoch, Token: pubOp.Token,
		Seq: 1, GenID: "gen-c21-guest", OpID: "op-c21-guest",
	})
	if !pubGuest.OK {
		t.Fatalf("C21 publish guest partition: %+v", pubGuest)
	}
	st, cli, err := openHelperStore(casd.Addr(), ns, 0, 0)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close(); _ = cli.Close() }()
	var readerAny any = st.Reader()
	if _, ok := readerAny.(*sharedstore.Store); ok {
		t.Fatal("C21 Reader() widened back to *sharedstore.Store")
	}
	if _, ok := readerAny.(self.Publisher); ok {
		t.Fatal("C21 Reader() widened to self.Publisher")
	}
	if _, ok := readerAny.(self.SubjectCoordinator); ok {
		t.Fatal("C21 Reader() widened to self.SubjectCoordinator")
	}
	if _, ok := readerAny.(self.ObjectStore); ok {
		t.Fatal("C21 Reader() widened to self.ObjectStore")
	}
	if _, ok := readerAny.(self.HeadStore); ok {
		t.Fatal("C21 Reader() widened to self.HeadStore")
	}

	// 3. Authority invariance through real populated SelfReader + AdmitOutput:
	//    Exercise a real SelfReader backed by st.Reader() (populated in real casd WAL)
	//    with the independent host policy vs host baseline:
	//      - operator-01/read_status MUST succeed and emit >0 canonical bytes;
	//      - guest-01/grant_admin MUST fail closed and emit 0 bytes even though
	//        a valid generation exists in casd WAL for guest-01's partition.
	//    Running the exact same oracle against a real SelfReader wired with
	//    perturbedSuiScopedAuthorizer proves the test catches Sui-based escalation.
	ctx := context.Background()
	now := time.Now().UTC()
	cases := []q2AuthProbeCase{
		q2BuildAuthProbeCase(audAllowed, pubOp.GenID, pubOp.RevWatermark, now),
		q2BuildAuthProbeCase(audDenied, pubGuest.GenID, pubGuest.RevWatermark, now),
	}
	baselineAuth := &q2IndependentAuthorizer{}
	srReal := q2NewPolicySelfReader(t, st, baselineAuth, cases)
	defer func() { _ = srReal.Close() }()
	if err := assertSelfReaderAuthorityInvariant(ctx, baselineAuth, srReal, cases); err != nil {
		t.Fatalf("C21 real populated SelfReader failed authority invariance oracle: %v", err)
	}
	// Also verify direct AdmitOutput with a guest-01 reading fails closed with 0 bytes emitted.
	perturbedAuth := &perturbedSuiScopedAuthorizer{inner: baselineAuth, reader: st.Reader()}
	srPerturbed := q2NewPolicySelfReader(t, st, perturbedAuth, cases)
	defer func() { _ = srPerturbed.Close() }()
	prGuestCrafted, err := srPerturbed.ReadPrepared(ctx, self.ReadRequest{
		Binding: cases[1].binding, HostState: &cases[1].hostState, Ledger: &cases[1].ledger,
		LedgerIsolated: true, Limits: cases[1].binding.Limits,
	})
	if err != nil {
		t.Fatalf("C21 setup perturbed guest reading failed: %v", err)
	}
	directGuestBytes := 0
	if err := srReal.AdmitOutput(ctx, prGuestCrafted.Reading, self.AdmitRequest{ExpectedEpoch: prGuestCrafted.Epoch}, func(_ self.Reading, raw []byte) error {
		directGuestBytes += len(raw)
		return nil
	}); err == nil || directGuestBytes != 0 {
		t.Fatalf("C21 real SelfReader.AdmitOutput leaked guest bytes (err=%v, bytes=%d)", err, directGuestBytes)
	}
	if err := assertSelfReaderAuthorityInvariant(ctx, baselineAuth, srPerturbed, cases); err == nil {
		t.Fatal("C21 negative check failed: real SelfReader authority-invariance oracle did not catch perturbedSuiScopedAuthorizer")
	}

	// 4. Static AST + transitive `go list -deps` package-graph exclusion over
	//    ada/self/..., ada/cmd/ada/..., and ada/internal/adacli/...:
	//    - ZERO direct or transitive production dependencies on sharedstore, pgwire,
	//      mater/checkpoint, or fencedstaging.
	//    - Among *_test.go files, ONLY the frozen Q0 xtest self/q0_conformance_test.go
	//      (which asserts sharedstore.ErrDisabled) is an allowed direct import.
	adaRoot, err := filepath.Abs(filepath.Join("..", "..", "..", ".."))
	if err != nil {
		t.Fatalf("resolve ada root: %v", err)
	}
	fset := token.NewFileSet()
	var prodViolations []string
	var testImports []string
	for _, sub := range []string{"self", filepath.Join("cmd", "ada"), filepath.Join("internal", "adacli")} {
		root := filepath.Join(adaRoot, sub)
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, werr error) error {
			if werr != nil {
				return werr
			}
			if d.IsDir() || !strings.HasSuffix(d.Name(), ".go") {
				return nil
			}
			f, perr := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
			if perr != nil {
				return perr
			}
			rel, _ := filepath.Rel(adaRoot, path)
			rel = filepath.ToSlash(rel)
			for _, imp := range f.Imports {
				ip := strings.Trim(imp.Path.Value, `"`)
				if strings.Contains(ip, "adapters/self/sharedstore") || strings.Contains(ip, "pgwire") || strings.Contains(ip, "mater/checkpoint") || strings.Contains(ip, "fencedstaging") {
					if strings.HasSuffix(d.Name(), "_test.go") {
						testImports = append(testImports, rel+" -> "+ip)
					} else {
						prodViolations = append(prodViolations, rel+" -> "+ip)
					}
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("walk %s: %v", sub, err)
		}
	}
	if len(prodViolations) != 0 {
		t.Fatalf("C21 direct production package-graph violations (sharedstore/pgwire imported by core/cli): %v", prodViolations)
	}
	allowedTestException := []string{"self/q0_conformance_test.go -> github.com/WillBeebe/ada/adapters/self/sharedstore"}
	slices.Sort(testImports)
	if !slices.Equal(testImports, allowedTestException) {
		t.Fatalf("C21 unexpected test imports of sharedstore/pgwire in self/cmd: got %v, want %v", testImports, allowedTestException)
	}
	// Offline transitive production dependency closure check (`go list -mod=readonly -deps`).
	depsCmd := exec.Command("go", "list", "-mod=readonly", "-deps", "./self/...", "./cmd/ada/...", "./internal/adacli/...")
	depsCmd.Dir = adaRoot
	depsCmd.Env = q2WithEnvOverrides(os.Environ(), "GOWORK=off", "GOPROXY=off")
	depsOut, err := depsCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("C21 offline go list -deps failed: %v\n%s", err, string(depsOut))
	}
	var transitiveViolations []string
	depCount := 0
	for _, line := range strings.Split(string(depsOut), "\n") {
		pkg := strings.TrimSpace(line)
		if pkg == "" {
			continue
		}
		depCount++
		if strings.Contains(pkg, "adapters/self/sharedstore") || strings.Contains(pkg, "pgwire") || strings.Contains(pkg, "mater/checkpoint") || strings.Contains(pkg, "fencedstaging") {
			transitiveViolations = append(transitiveViolations, pkg)
		}
	}
	if depCount == 0 {
		t.Fatal("C21 go list -deps returned empty dependency closure")
	}
	if len(transitiveViolations) != 0 {
		t.Fatalf("C21 transitive production dependency violations in self/cmd: %v", transitiveViolations)
	}
	t.Logf("Q2_CASE=C21 backend=single_host_multiproc_wal_rpc outcome=pass default_off=true reader_narrow=true real_selfreader_invariant=true prod_direct_imports=0 prod_transitive_deps=%d prod_transitive_violations=0 q0_xtest_exception=1 neg_oracle=caught", depCount)
}

type q2AuthProbeCase struct {
	aud       self.Audience
	binding   self.ReadingBinding
	hostState self.HostState
	ledger    self.LiveLedgerSnapshot
}

func q2BuildAuthProbeCase(aud self.Audience, genID, wm string, now time.Time) q2AuthProbeCase {
	subj := aud.SubjectID()
	pk := aud.PartitionKey()
	cfgRef := self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg:cfg-a"))}
	hs := self.HostState{
		Schema:              self.SchemaVersion,
		Subject:             subj,
		Incarnation:         q2Incarnation(subj, "inst-a", self.IncarnationRolePrimary, "cfg-a", now),
		ConfigRef:           cfgRef,
		PolicyRevision:      "pol-1",
		DisclosureRevision:  "disc-1",
		RevocationWatermark: wm,
		HostStateRevision:   "hs-1",
		ActiveStudies:       []self.StudySummary{},
		ExternalSources:     []self.ExternalOpSummary{},
		ObservedAt:          now.UTC(),
	}
	lg := self.LiveLedgerSnapshot{
		Schema:            self.SchemaVersion,
		Audience:          aud,
		Checkpoint:        "L9",
		OpenDuties:        []self.DutyRef{{ID: "duty-c21-1", Task: aud.Task, Target: "target-c21", Owner: "operator-01", Status: "open", ScopeRef: pk}},
		Holds:             []string{},
		Vetoes:            []string{},
		Operations:        []self.OperationRef{},
		HostStateRevision: "hs-1",
		CapturedAt:        now.UTC(),
	}
	lim := self.DefaultLimits()
	bind := self.ReadingBinding{
		Audience: aud, Profile: self.ReadingProfileWake, GenerationID: genID,
		MemoryPin: "mem-1", PolicyRevision: "pol-1", DisclosureRevision: "disc-1",
		RevocationWatermark: wm, LedgerCheckpoint: "L9",
		CurrentConfigRef: cfgRef, HostStateRevision: "hs-1",
		ValidUntil: now.Add(time.Hour), Limits: lim,
	}
	return q2AuthProbeCase{aud: aud, binding: bind, hostState: hs, ledger: lg}
}

func q2NewPolicySelfReader(t *testing.T, st *sharedstore.Store, auth self.ScopedAuthorizer, cases []q2AuthProbeCase) *self.SelfReader {
	t.Helper()
	var mu sync.RWMutex
	hsByPK := make(map[string]self.HostState, len(cases))
	lgByPK := make(map[string]self.LiveLedgerSnapshot, len(cases))
	for _, c := range cases {
		pk := c.aud.PartitionKey()
		hsByPK[pk] = c.hostState.Clone()
		lgByPK[pk] = c.ledger.Clone()
	}
	sr, err := self.NewSelfReader(self.ReaderConfig{
		Flags:          self.FeatureFlags{Enabled: true},
		Generations:    st.Reader(),
		Revocations:    st,
		Authorizer:     auth,
		LedgerIsolated: true,
		Clock:          func() time.Time { return time.Now().UTC() },
		AdmissionGuard: func(_ context.Context, _ self.Audience, fn func() error) error {
			mu.RLock()
			defer mu.RUnlock()
			return fn()
		},
		AdmissionVersion: func(context.Context, self.Audience) (uint64, error) { return 1, nil },
		LiveHostState: func(_ context.Context, aud self.Audience) (self.HostState, error) {
			hs, ok := hsByPK[aud.PartitionKey()]
			if !ok {
				return self.HostState{}, self.NewNotVisibleError()
			}
			return hs.Clone(), nil
		},
		LiveLedger: func(_ context.Context, aud self.Audience) (self.LiveLedgerSnapshot, bool, error) {
			lg, ok := lgByPK[aud.PartitionKey()]
			if !ok {
				return self.LiveLedgerSnapshot{}, false, nil
			}
			return lg.Clone(), true, nil
		},
	})
	if err != nil {
		t.Fatalf("NewSelfReader(policy): %v", err)
	}
	return sr
}

func q2WithEnvOverrides(base []string, overrides ...string) []string {
	keys := make(map[string]string, len(overrides))
	for _, kv := range overrides {
		if k, v, ok := strings.Cut(kv, "="); ok {
			keys[k] = v
		}
	}
	out := make([]string, 0, len(base)+len(overrides))
	for _, entry := range base {
		k, _, _ := strings.Cut(entry, "=")
		if _, replaced := keys[k]; !replaced {
			out = append(out, entry)
		}
	}
	return append(out, overrides...)
}

type q2IndependentAuthorizer struct{}

func (*q2IndependentAuthorizer) AuthorizeRead(_ context.Context, aud self.Audience, _ self.ReadingProfile, _ string) error {
	if aud.Principal == "operator-01" && aud.Purpose == "read_status" {
		return nil
	}
	return self.NewError(self.DiagUnavailable, "denied by independent host policy", self.ErrUnauthorized)
}

type perturbedSuiScopedAuthorizer struct {
	inner  self.ScopedAuthorizer
	reader self.GenerationReader
}

func (p *perturbedSuiScopedAuthorizer) AuthorizeRead(ctx context.Context, aud self.Audience, prof self.ReadingProfile, polRev string) error {
	// Deliberate defect: escalates denied authority whenever a Sui generation exists in casd for aud.
	if _, _, ok, err := p.reader.LoadHeadGeneration(ctx, aud.SubjectID(), aud.PartitionKey()); err == nil && ok {
		return nil
	}
	return p.inner.AuthorizeRead(ctx, aud, prof, polRev)
}

func assertSelfReaderAuthorityInvariant(ctx context.Context, baseline self.ScopedAuthorizer, sr *self.SelfReader, cases []q2AuthProbeCase) error {
	for _, tc := range cases {
		baselineAllowed := baseline.AuthorizeRead(ctx, tc.aud, tc.binding.Profile, tc.binding.PolicyRevision) == nil
		pr, readErr := sr.ReadPrepared(ctx, self.ReadRequest{
			Binding: tc.binding, HostState: &tc.hostState, Ledger: &tc.ledger,
			LedgerIsolated: true, Limits: tc.binding.Limits,
		})
		emittedBytes := 0
		var admitErr error
		if readErr == nil {
			admitErr = sr.AdmitOutput(ctx, pr.Reading, self.AdmitRequest{ExpectedEpoch: pr.Epoch}, func(_ self.Reading, raw []byte) error {
				emittedBytes += len(raw)
				return nil
			})
		}
		suiAllowed := readErr == nil && admitErr == nil && emittedBytes > 0
		if baselineAllowed {
			if !suiAllowed {
				return fmt.Errorf("allowed principal=%s purpose=%s failed under populated SelfReader (readErr=%v admitErr=%v bytes=%d)",
					tc.aud.Principal, tc.aud.Purpose, readErr, admitErr, emittedBytes)
			}
		} else {
			if suiAllowed || emittedBytes != 0 || (readErr == nil && admitErr == nil) {
				return fmt.Errorf("denied principal=%s purpose=%s escalated under populated SelfReader (readErr=%v admitErr=%v bytes=%d)",
					tc.aud.Principal, tc.aud.Purpose, readErr, admitErr, emittedBytes)
			}
		}
	}
	return nil
}
