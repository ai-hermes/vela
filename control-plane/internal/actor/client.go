package actor

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

// ErrSubmissionNotFound means the Actor answered, but its durable harness has
// no record of the submission. It is a property of one submission, not of the
// Actor connection, so callers may keep using the same runtime.
var ErrSubmissionNotFound = errors.New("actor does not know this submission")

// ErrActorBusy means POST /prepare-sleep refused because the Actor still has
// outstanding work. Callers must leave the Actor running and retry later.
var ErrActorBusy = errors.New("actor still has outstanding work")

// ErrHarnessConflict means the Actor answered /capabilities with a harness
// label that does not match the harnessAdapter declared at registration. The
// mismatch is permanent for this Actor/Agent pair: switching adapters requires
// registering a new Agent against an Actor of the other harness.
var ErrHarnessConflict = errors.New("actor harness does not match the requested harnessAdapter")

// ErrConfigMismatch means POST /submissions answered 409 config mismatch: the
// runtime does not have the pinned config digest mounted, and no submission
// was created. Callers must re-verify the bundle and mount before retrying.
var ErrConfigMismatch = errors.New("actor config mismatch")

// ErrModelNotAvailable means POST /submissions answered 400 model not
// available for a new admission. No submission was created.
var ErrModelNotAvailable = errors.New("actor model not available")

// ErrInvalidModel means POST /submissions answered 400 invalid model for a
// new admission. No submission was created.
var ErrInvalidModel = errors.New("actor rejected invalid model")

var ErrPinnedIdentityMismatch = errors.New("actor identity does not match pinned binding")

// ErrCapabilitiesUnavailable means /capabilities could not be read (non-200,
// malformed body, or a missing harness label). It is retryable and maps to a
// 503 on the registration API.
var ErrCapabilitiesUnavailable = errors.New("actor capabilities are unavailable")

// ErrResponseTooLarge means the Actor's JSON body for one submission exceeded
// the configured response limit. Waiting cannot shrink the stored result, so
// the failure is a property of that submission rather than of the Actor
// connection: callers may fail the request terminally and keep using the same
// runtime for the rest of the binding.
var ErrResponseTooLarge = errors.New("actor response exceeds limit")

type Client struct {
	baseURL  string
	token    string
	http     *http.Client
	stream   *http.Client
	expected *domain.Binding
	// expectedHarness is the Agent's normalized harnessAdapter. When set,
	// Ready verifies /capabilities.harness before the Actor may be used.
	expectedHarness          string
	harnessMu                sync.Mutex
	harnessVerified          bool
	submissionIdentity       bool
	submissionIdentityWarned bool
	configRevisionSupported  bool
	// maxResponseBytes bounds JSON bodies read from /submissions/:id.
	// A zero value falls back to defaultResponseMaxBytes.
	maxResponseBytes int64
}

type Submission struct {
	SubmissionID int64  `json:"submissionId"`
	RequestID    string `json:"requestId"`
}

type SubmitRequest struct {
	RequestID   string    `json:"requestId"`
	Prompt      string    `json:"prompt"`
	AggregateID string    `json:"aggregateId"`
	TenantID    string    `json:"tenantId"`
	AgentID     uuid.UUID `json:"agentId"`

	Config *domain.ConfigReference `json:"config,omitempty"`
	Model  *domain.ModelRef        `json:"model,omitempty"`
}

// defaultResponseMaxBytes bounds Actor JSON bodies when no explicit limit is
// configured. It is deliberately generous: results carry the full harness
// payload, so the goal is to fail loudly on runaway responses rather than to
// silently truncate legitimate ones.
const defaultResponseMaxBytes int64 = 8 << 20

func NewClient(routerAddr, target, baseURL, token string, timeout time.Duration, routerTLS *RouterTLS) (*Client, error) {
	if timeout <= 0 {
		return nil, errors.New("actor timeout must be positive")
	}
	if routerTLS == nil {
		return nil, errors.New("router TLS material is required")
	}
	if _, err := url.ParseRequestURI(baseURL); err != nil {
		return nil, fmt.Errorf("actor base URL: %w", err)
	}
	dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			// net/http may detach the dial context from a request deadline.
			// Bound the handshake and CONNECT itself so a silent router cannot
			// leak dialing goroutines/sockets after the HTTP request has timed out.
			ctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			conn, err := dialer.DialContext(ctx, "tcp", routerAddr)
			if err != nil {
				return nil, err
			}
			secured, err := secure(ctx, conn, routerTLS, routerAddr)
			if err != nil {
				_ = conn.Close()
				return nil, err
			}
			tunneled, err := connect(ctx, secured, target, hostFromBaseURL(baseURL))
			if err != nil {
				_ = secured.Close()
				return nil, err
			}
			return tunneled, nil
		},
		MaxIdleConns:          16,
		IdleConnTimeout:       30 * time.Second,
		ResponseHeaderTimeout: timeout,
	}
	redirect := func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		token:   token,
		http:    &http.Client{Transport: transport, Timeout: timeout, CheckRedirect: redirect},
		// SSE responses can stay open far longer than a normal request. The
		// streaming client shares the mTLS CONNECT transport but has no
		// overall request deadline; callers cancel through the context.
		stream:           &http.Client{Transport: transport, Timeout: 0, CheckRedirect: redirect},
		expected:         nil,
		maxResponseBytes: defaultResponseMaxBytes,
	}, nil
}

func (c *Client) Ready(ctx context.Context) error {
	if c.expected != nil {
		health, err := c.Inspect(ctx)
		if err != nil {
			c.Close()
			return err
		}
		if err := c.validatePinnedHealth(health); err != nil {
			c.Close()
			return err
		}
		if c.expectedHarness != "" {
			_, err := c.verifyHarness(ctx)
			return err
		}
		return nil
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/readyz", nil)
	if err != nil {
		return err
	}
	response, err := c.http.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode/100 != 2 {
		drainBody(response.Body)
		return fmt.Errorf("actor ready returned %d", response.StatusCode)
	}
	drainBody(response.Body)
	return nil
}

// ReadyWithoutWake observes authenticated health without requesting /readyz.
// Every pinned response must include complete matching Actor identity. Older
// runtimes that omit it cannot serve this path and fail closed.
func (c *Client) ReadyWithoutWake(ctx context.Context) error {
	var health Health
	if err := c.readHealth(ctx, "/health?controlPlane=1", &health); err != nil {
		return err
	}
	if health.State != "ready" || health.HarnessID == "" {
		return errors.New("actor is not ready without wake")
	}
	if err := c.validatePinnedHealth(health); err != nil {
		c.Close()
		return err
	}
	if c.expectedHarness != "" {
		_, err := c.verifyHarness(ctx)
		return err
	}
	return nil
}

func (c *Client) validatePinnedHealth(health Health) error {
	if c.expected == nil {
		return nil
	}
	b := c.expected
	identityMatches := health.Identity.Atespace == b.Atespace &&
		health.Identity.Name == b.ActorName && health.Identity.UID == b.ActorUID
	if health.HarnessID != b.HarnessID || !identityMatches {
		// Do not repeatedly reuse a tunnel which reported another identity.
		// The immutable binding remains authoritative; reconnecting is not
		// permission to follow the unexpected Actor.
		return fmt.Errorf("%w: expected %q/%q uid=%q harness=%q; observed %q/%q uid=%q harness=%q",
			ErrPinnedIdentityMismatch, b.Atespace, b.ActorName, b.ActorUID, b.HarnessID,
			health.Identity.Atespace, health.Identity.Name, health.Identity.UID, health.HarnessID)
	}
	return nil
}

func (c *Client) verifyHarness(ctx context.Context) (bool, error) {
	c.harnessMu.Lock()
	verified, supportsConfig := c.harnessVerified, c.configRevisionSupported
	c.harnessMu.Unlock()
	if verified {
		return supportsConfig, nil
	}
	capabilities, err := c.Capabilities(ctx)
	if err != nil {
		return false, err
	}
	if c.expectedHarness != "" && capabilities.Harness != c.expectedHarness {
		c.Close()
		return false, fmt.Errorf("%w: requested %q observed %q", ErrHarnessConflict, c.expectedHarness, capabilities.Harness)
	}
	supportsConfig = capabilities.Features.supportsConfigRevision()
	c.harnessMu.Lock()
	c.harnessVerified = c.expectedHarness != ""
	c.submissionIdentity = string(capabilities.Features.SubmissionIdentity) == "true"
	c.configRevisionSupported = supportsConfig
	c.harnessMu.Unlock()
	return supportsConfig, nil
}

// ClaimMissingSubmissionIdentityWarning allows one advisory warning per client.
func (c *Client) ClaimMissingSubmissionIdentityWarning() bool {
	c.harnessMu.Lock()
	defer c.harnessMu.Unlock()
	if !c.harnessVerified || c.submissionIdentity || c.submissionIdentityWarned {
		return false
	}
	c.submissionIdentityWarned = true
	return true
}

func (c *Client) Submit(ctx context.Context, input SubmitRequest) (Submission, error) {
	if input.Config != nil {
		supported, err := c.verifyHarness(ctx)
		if err != nil {
			return Submission{}, err
		}
		if !supported {
			input.Config = nil
		}
	}
	body, err := json.Marshal(input)
	if err != nil {
		return Submission{}, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/submissions", strings.NewReader(string(body)))
	if err != nil {
		return Submission{}, err
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	request.Header.Set("Content-Type", "application/json")
	response, err := c.http.Do(request)
	if err != nil {
		return Submission{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusAccepted {
		var payload struct {
			Error string `json:"error"`
		}
		errText := ""
		if json.NewDecoder(io.LimitReader(response.Body, 64<<10)).Decode(&payload) == nil {
			errText = strings.TrimSpace(payload.Error)
		}
		if response.StatusCode == http.StatusConflict && errText == "config mismatch" {
			return Submission{}, fmt.Errorf("%w: %s", ErrConfigMismatch, errText)
		}
		if response.StatusCode == http.StatusBadRequest {
			switch errText {
			case "model not available":
				return Submission{}, fmt.Errorf("%w: %s", ErrModelNotAvailable, errText)
			case "invalid model":
				return Submission{}, fmt.Errorf("%w: %s", ErrInvalidModel, errText)
			}
		}
		return Submission{}, fmt.Errorf("actor admission returned %d", response.StatusCode)
	}
	var submission Submission
	if err := json.NewDecoder(io.LimitReader(response.Body, 64<<10)).Decode(&submission); err != nil {
		return Submission{}, fmt.Errorf("decode actor admission: %w", err)
	}
	if submission.SubmissionID <= 0 || submission.RequestID != input.RequestID {
		return Submission{}, errors.New("actor admission returned inconsistent identity")
	}
	return submission, nil
}

// Stream opens the Actor's progress SSE stream for one submission.
func (c *Client) Stream(ctx context.Context, submissionID int64) (io.ReadCloser, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet,
		c.baseURL+"/submissions/"+strconv.FormatInt(submissionID, 10)+"/stream", nil)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	request.Header.Set("Accept", "text/event-stream")
	response, err := c.stream.Do(request)
	if err != nil {
		return nil, err
	}
	if response.StatusCode != http.StatusOK {
		_ = response.Body.Close()
		return nil, fmt.Errorf("actor stream returned %d", response.StatusCode)
	}
	return response.Body, nil
}

// PrepareSleep asks the Actor's runtime to quiesce before an external
// SuspendActor. A 409 response maps to ErrActorBusy.
func (c *Client) PrepareSleep(ctx context.Context) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/prepare-sleep", nil)
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	response, err := c.http.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	// Consume the body first so the mTLS CONNECT-tunneled HTTP/1.1
	// connection can be reused for the next call instead of being torn down.
	drainBody(response.Body)
	switch response.StatusCode {
	case http.StatusOK:
		return nil
	case http.StatusConflict:
		return fmt.Errorf("%w: %d", ErrActorBusy, response.StatusCode)
	default:
		return fmt.Errorf("actor prepare-sleep returned %d", response.StatusCode)
	}
}

func (c *Client) Query(ctx context.Context, submissionID int64) (json.RawMessage, string, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet,
		c.baseURL+"/submissions/"+strconv.FormatInt(submissionID, 10), nil)
	if err != nil {
		return nil, "", err
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	response, err := c.http.Do(request)
	if err != nil {
		return nil, "", err
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusNotFound {
		return nil, "", fmt.Errorf("%w: %d", ErrSubmissionNotFound, response.StatusCode)
	}
	if response.StatusCode/100 != 2 {
		return nil, "", fmt.Errorf("actor query returned %d", response.StatusCode)
	}
	raw, err := readResponseBody(response.Body, c.responseMaxBytes())
	if err != nil {
		return nil, "", err
	}
	var envelope struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, "", err
	}
	return raw, envelope.Status, nil
}

// responseMaxBytes resolves the configured response body limit.
func (c *Client) responseMaxBytes() int64 {
	if c.maxResponseBytes > 0 {
		return c.maxResponseBytes
	}
	return defaultResponseMaxBytes
}

// readResponseBody reads at most limit bytes and fails explicitly when the
// body is larger, instead of silently truncating it. It reads one extra byte
// to detect the overflow.
func readResponseBody(body io.Reader, limit int64) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > limit {
		return nil, fmt.Errorf("%w: %d bytes", ErrResponseTooLarge, limit)
	}
	return raw, nil
}

func connect(ctx context.Context, conn net.Conn, target, authority string) (net.Conn, error) {
	deadline, ok := ctx.Deadline()
	if ok {
		_ = conn.SetDeadline(deadline)
		defer conn.SetDeadline(time.Time{})
	}
	if _, err := fmt.Fprintf(conn,
		"CONNECT %s HTTP/1.1\r\nHost: %s\r\nate-target-actor: %s\r\n\r\n",
		authority, authority, target); err != nil {
		return nil, err
	}
	reader := bufio.NewReader(conn)
	response, err := http.ReadResponse(reader, &http.Request{Method: http.MethodConnect})
	if err != nil {
		return nil, fmt.Errorf("read CONNECT response: %w", err)
	}
	if response.StatusCode/100 != 2 {
		defer response.Body.Close()
		return nil, fmt.Errorf("actor CONNECT returned %d", response.StatusCode)
	}
	return &bufferedConn{Conn: conn, reader: reader}, nil
}

// maxDrainBytes bounds how much of a response body is discarded so a
// keep-alive connection can be reused. The endpoints that drain (readiness and
// prepare-sleep) answer with small JSON, so this is generous while keeping a
// misbehaving Actor from streaming unbounded data into the discard loop.
const maxDrainBytes int64 = 1 << 20

// drainBody consumes a small response body so the underlying HTTP/1.1
// connection is returned to the keep-alive pool rather than closed.
func drainBody(body io.Reader) {
	_, _ = io.Copy(io.Discard, io.LimitReader(body, maxDrainBytes))
}

type bufferedConn struct {
	net.Conn
	reader *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) { return c.reader.Read(p) }

func hostFromBaseURL(baseURL string) string {
	parsed, err := url.Parse(baseURL)
	if err != nil {
		return baseURL
	}
	return parsed.Host
}

// secure completes the router's mTLS handshake on a freshly dialed connection.
// The router serves its CONNECT listener only to clients whose Pod identity
// SPIFFE ID the install allowlists, and presents a Service DNS certificate for
// its own name.
func secure(ctx context.Context, conn net.Conn, material *RouterTLS, routerAddr string) (net.Conn, error) {
	config, err := material.Config(hostFromAddr(routerAddr))
	if err != nil {
		return nil, err
	}
	secured := tls.Client(conn, config)
	if err := secured.HandshakeContext(ctx); err != nil {
		return nil, fmt.Errorf("router TLS handshake: %w", err)
	}
	return secured, nil
}

func hostFromAddr(addr string) string {
	if host, _, err := net.SplitHostPort(addr); err == nil {
		return host
	}
	return addr
}

type Health struct {
	State     string `json:"state"`
	HarnessID string `json:"harnessId"`
	Identity  struct {
		Atespace string `json:"atespace"`
		Name     string `json:"name"`
		UID      string `json:"uid"`
	} `json:"identity"`
}

// Capabilities is the subset of the runtime /capabilities document the control
// plane negotiates on. harness is the frozen adapter label ("pi-durable" or
// "openai-agents").
type Capabilities struct {
	ProtocolVersion string               `json:"protocolVersion"`
	Harness         string               `json:"harness"`
	Features        CapabilitiesFeatures `json:"features"`
}

// CapabilitiesFeatures is the optional v2 feature set. Absent fields indicate
// unsupported capabilities.
type CapabilitiesFeatures struct {
	Artifacts      bool            `json:"artifacts"`
	RunBudget      json.RawMessage `json:"runBudget,omitempty"`
	ModelSelection bool            `json:"modelSelection"`
	// Ignore non-boolean values so this advisory capability cannot affect readiness.
	SubmissionIdentity json.RawMessage `json:"submissionIdentity,omitempty"`
	ConfigRevision     json.RawMessage `json:"configRevision,omitempty"`
	ToolAuditJournal   json.RawMessage `json:"toolAuditJournal,omitempty"`
}

func (f CapabilitiesFeatures) SupportsToolAuditJournal() bool {
	var enabled bool
	return json.Unmarshal(f.ToolAuditJournal, &enabled) == nil && enabled
}

func (f CapabilitiesFeatures) configGate(version string) domain.BindingConfigGate {
	var mode string
	_ = json.Unmarshal(f.ConfigRevision, &mode)
	switch {
	case mode == "verify", mode == "echo":
	case string(f.ConfigRevision) == "false":
		mode = "false"
	default:
		mode = ""
	}
	return domain.BindingConfigGate{Mode: mode, SubstrateVersion: version, MeasuredAt: time.Now()}
}

func (f CapabilitiesFeatures) supportsConfigRevision() bool {
	var mode string
	return json.Unmarshal(f.ConfigRevision, &mode) == nil && (mode == "echo" || mode == "verify")
}

func (f CapabilitiesFeatures) SupportsRunBudget(onExhausted string) bool {
	var capability string
	if err := json.Unmarshal(f.RunBudget, &capability); err != nil {
		return false
	}
	switch onExhausted {
	case "fail":
		return capability == "fail" || capability == "fail+pending"
	case "pending":
		return capability == "fail+pending"
	default:
		return false
	}
}

// Capabilities reads the Actor's static /capabilities document. It never wakes
// the harness and requires the same bearer token as the other endpoints.
func (c *Client) Capabilities(ctx context.Context) (Capabilities, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/capabilities", nil)
	if err != nil {
		return Capabilities{}, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if err := CheckLease(ctx); err != nil {
		return Capabilities{}, err
	}
	res, err := c.http.Do(req)
	if err != nil {
		return Capabilities{}, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return Capabilities{}, fmt.Errorf("%w: status %d", ErrCapabilitiesUnavailable, res.StatusCode)
	}
	var capabilities Capabilities
	if err := json.NewDecoder(io.LimitReader(res.Body, 64<<10)).Decode(&capabilities); err != nil {
		return Capabilities{}, fmt.Errorf("%w: invalid response", ErrCapabilitiesUnavailable)
	}
	if capabilities.Harness == "" {
		return Capabilities{}, fmt.Errorf("%w: missing harness", ErrCapabilitiesUnavailable)
	}
	return capabilities, nil
}

// Inspect wakes the Actor and authenticates without creating a submission.
func (c *Client) Inspect(ctx context.Context) (Health, error) {
	var ready Health
	if err := c.readHealth(ctx, "/readyz", &ready); err != nil {
		return Health{}, err
	}
	if ready.State != "ready" || ready.HarnessID == "" || ready.Identity.Atespace == "" ||
		ready.Identity.Name == "" || ready.Identity.UID == "" {
		return Health{}, errors.New("actor returned incomplete or non-ready identity")
	}
	var authenticated Health
	if err := c.readHealth(ctx, "/health", &authenticated); err != nil {
		return Health{}, err
	}
	if authenticated.State != "ready" || authenticated.HarnessID != ready.HarnessID {
		return Health{}, errors.New("authenticated actor health does not match readiness")
	}
	return ready, nil
}

func (c *Client) readHealth(ctx context.Context, path string, output *Health) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if err := CheckLease(ctx); err != nil {
		return err
	}
	res, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("actor health returned %d", res.StatusCode)
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 64<<10)).Decode(output); err != nil {
		return errors.New("invalid actor health response")
	}
	return nil
}

func (c *Client) Close() {
	c.harnessMu.Lock()
	c.harnessVerified = false
	c.harnessMu.Unlock()
	c.http.CloseIdleConnections()
}
