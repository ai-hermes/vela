package api

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

func TestConsumeProgressStreamParsesFrames(t *testing.T) {
	input := ": keepalive\n\n" +
		"event: request\ndata: {\"status\":\"admitted\"}\n\n" +
		"event: progress\ndata: {\"seq\":1,\"submissionId\":5}\n\n" +
		"event: progress\ndata: {\"seq\":2,\ndata: \"state\":\"running\"}\n\n" +
		"event: other\ndata: ignored\n\n" +
		"event: progress\r\ndata: {\"seq\":3}\r\n\r\n"
	var got []string
	err := consumeProgressStream(iotest.OneByteReader(strings.NewReader(input)), func(data json.RawMessage) error {
		got = append(got, string(data))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		`{"seq":1,"submissionId":5}`,
		"{\"seq\":2,\n\"state\":\"running\"}",
		`{"seq":3}`,
	}
	if len(got) != len(want) {
		t.Fatalf("emitted %d frames (%q), want %d", len(got), got, len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("frame %d = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestConsumeProgressStreamHandlesEOFAndErrors(t *testing.T) {
	if err := consumeProgressStream(strings.NewReader("event: progress\ndata: {\"seq\":1}"), func(json.RawMessage) error {
		t.Fatal("incomplete frame without a blank line must not be dispatched")
		return nil
	}); err != nil {
		t.Fatalf("clean EOF returned %v", err)
	}
	broken := io.MultiReader(strings.NewReader("event: progress\ndata: {}\n\n"), errReader{})
	calls := 0
	err := consumeProgressStream(broken, func(json.RawMessage) error {
		calls++
		return nil
	})
	if !errors.Is(err, errTestStream) {
		t.Fatalf("read error = %v, want %v", err, errTestStream)
	}
	if calls != 1 {
		t.Fatalf("emitted %d frames before error, want 1", calls)
	}
	if err := consumeProgressStream(strings.NewReader("event: progress\ndata: {}\n\n"), func(json.RawMessage) error {
		return errTestStream
	}); !errors.Is(err, errTestStream) {
		t.Fatalf("emit error = %v, want %v", err, errTestStream)
	}
}

var errTestStream = errors.New("stream read failed")

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errTestStream }

type stubStore struct {
	RequestStore
	mu      sync.Mutex
	request domain.Request
}

func (s *stubStore) Authenticate(context.Context, string) (string, error) {
	return s.request.TenantID, nil
}

func (s *stubStore) GetRequest(_ context.Context, tenantID string, id uuid.UUID) (domain.Request, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id != s.request.ID || tenantID != s.request.TenantID {
		return domain.Request{}, io.EOF
	}
	return s.request, nil
}

func (s *stubStore) update(change func(*domain.Request)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	change(&s.request)
}

type streamResolver struct{ runtime actor.Runtime }

func (r streamResolver) Resolve(context.Context, domain.Request) (actor.Runtime, error) {
	return r.runtime, nil
}

type fakeStreamRuntime struct {
	frames  []string
	err     error
	closed  chan struct{}
	writeMu sync.Mutex
}

func (r *fakeStreamRuntime) Ready(context.Context) error { return nil }

func (r *fakeStreamRuntime) Submit(context.Context, string, string, string) (actor.Submission, error) {
	return actor.Submission{}, errors.New("not used")
}

func (r *fakeStreamRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", errors.New("not used")
}

func (r *fakeStreamRuntime) Stream(ctx context.Context, _ int64) (io.ReadCloser, error) {
	if r.err != nil {
		return nil, r.err
	}
	reader, writer := io.Pipe()
	go func() {
		defer writer.Close()
		for _, frame := range r.frames {
			select {
			case <-ctx.Done():
				return
			default:
			}
			if _, err := io.WriteString(writer, frame); err != nil {
				return
			}
		}
		<-ctx.Done()
	}()
	return &signallingReadCloser{ReadCloser: reader, closed: r.closed}, nil
}

type signallingReadCloser struct {
	io.ReadCloser
	closeOnce sync.Once
	closed    chan struct{}
}

func (s *signallingReadCloser) Close() error {
	err := s.ReadCloser.Close()
	s.closeOnce.Do(func() { close(s.closed) })
	return err
}

func newQueuedRequest() domain.Request {
	now := time.Now().UTC()
	return domain.Request{
		ID:          uuid.New(),
		TenantID:    "tenant-1",
		AgentID:     uuid.New(),
		RequestID:   "request-1",
		AggregateID: "default",
		Status:      "queued",
		CreatedAt:   now,
		UpdatedAt:   now,
	}
}

func startEventsRequest(t *testing.T, baseURL string, request domain.Request) *http.Response {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodGet,
		baseURL+"/v1/requests/"+request.ID.String()+"/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	httpRequest.Header.Set("Authorization", "Bearer token")
	res, err := http.DefaultClient.Do(httpRequest)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = res.Body.Close() })
	if res.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d", res.StatusCode)
	}
	return res
}

func readLines(t *testing.T, res *http.Response) chan string {
	t.Helper()
	lines := make(chan string, 256)
	go func() {
		defer close(lines)
		scanner := bufio.NewScanner(res.Body)
		for scanner.Scan() {
			lines <- scanner.Text()
		}
	}()
	return lines
}

func awaitLine(t *testing.T, lines <-chan string) string {
	t.Helper()
	select {
	case line, ok := <-lines:
		if !ok {
			t.Fatal("SSE stream closed before expected line")
		}
		return line
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for SSE line")
	}
	return ""
}

func drainLines(t *testing.T, lines <-chan string) []string {
	t.Helper()
	var got []string
	for {
		select {
		case line, ok := <-lines:
			if !ok {
				return got
			}
			got = append(got, line)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for SSE stream to close")
		}
	}
}

func TestEventsForwardsProgressAfterAdmissionAndClosesOnTerminal(t *testing.T) {
	request := newQueuedRequest()
	store := &stubStore{request: request}
	frames := []string{
		"event: progress\ndata: {\"seq\":1,\"submissionId\":73,\"state\":\"running\",\"text\":\"hel\"}\n\n",
		"event: keep-alive\ndata: ignored\n\n",
		"event: progress\ndata: {\"seq\":2,\"submissionId\":73,\"state\":\"running\",\"text\":\"hello\"}\n\n",
	}
	runtime := &fakeStreamRuntime{frames: frames, closed: make(chan struct{})}
	server := httptest.NewServer(API{
		Store: store, Resolver: streamResolver{runtime},
		EventPollInterval: 5 * time.Millisecond, HeartbeatInterval: time.Hour,
	}.Router())
	defer server.Close()

	res := startEventsRequest(t, server.URL, request)
	lines := readLines(t, res)

	initial := []string{awaitLine(t, lines), awaitLine(t, lines), awaitLine(t, lines), awaitLine(t, lines)}
	initialText := strings.Join(initial, "\n")
	if !containsLine(initial, "event: request") || !strings.Contains(initialText, `"status":"queued"`) {
		t.Fatalf("initial request frame = %q", initial)
	}

	store.update(func(r *domain.Request) {
		submissionID := int64(73)
		r.Status = "admitted"
		r.ActorSubmissionID = &submissionID
		r.UpdatedAt = r.UpdatedAt.Add(time.Millisecond)
	})

	var seen []string
	progressPayload := `{"seq":1,"submissionId":73,"state":"running","text":"hel"}`
	for {
		line := awaitLine(t, lines)
		seen = append(seen, line)
		if line == "data: "+progressPayload {
			break
		}
	}
	if !containsLine(seen, "event: progress") || !containsLine(seen, "event: request") {
		t.Fatalf("missing request/progress frame before snapshot: %q", seen)
	}

	store.update(func(r *domain.Request) {
		r.Status = "completed"
		r.Result = json.RawMessage(`{"status":"done","answerEntry":{"model":[]}}`)
		r.UpdatedAt = r.UpdatedAt.Add(time.Millisecond)
	})

	rest := drainLines(t, lines)
	all := append(seen, rest...)
	joined := strings.Join(all, "\n")
	if !strings.Contains(joined, "data: {\"seq\":2,\"submissionId\":73,\"state\":\"running\",\"text\":\"hello\"}") {
		t.Fatalf("second progress snapshot not forwarded verbatim: %s", joined)
	}
	if strings.Contains(joined, "ignored") {
		t.Fatalf("non-progress Actor event leaked: %s", joined)
	}
	if !strings.Contains(joined, `"status":"completed"`) {
		t.Fatalf("terminal request frame missing: %s", joined)
	}
	completedIndex := strings.Index(joined, `"status":"completed"`)
	progress2Index := strings.Index(joined, `"seq":2`)
	if progress2Index < 0 || progress2Index > completedIndex {
		t.Fatalf("progress must not follow terminal request frame: %s", joined)
	}
	select {
	case <-runtime.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Actor progress body was not closed after terminal state")
	}
}

func TestEventsKeepsStatusStreamWhenActorProgressFails(t *testing.T) {
	request := newQueuedRequest()
	submissionID := int64(9)
	request.Status = "admitted"
	request.ActorSubmissionID = &submissionID
	store := &stubStore{request: request}
	runtime := &fakeStreamRuntime{err: errors.New("actor stream returned 404")}
	server := httptest.NewServer(API{
		Store: store, Resolver: streamResolver{runtime},
		EventPollInterval: 5 * time.Millisecond, HeartbeatInterval: time.Hour,
	}.Router())
	defer server.Close()

	res := startEventsRequest(t, server.URL, request)
	lines := readLines(t, res)
	// Drain the initial admitted request frame.
	for i := 0; i < 4; i++ {
		awaitLine(t, lines)
	}
	// Give the failing progress relay a chance to run.
	time.Sleep(30 * time.Millisecond)
	store.update(func(r *domain.Request) {
		r.Status = "completed"
		r.Result = json.RawMessage(`{"status":"done","answerEntry":{"model":[]}}`)
		r.UpdatedAt = r.UpdatedAt.Add(time.Millisecond)
	})
	rest := drainLines(t, lines)
	joined := strings.Join(rest, "\n")
	if strings.Contains(joined, "event: progress") || strings.Contains(joined, "event: error") {
		t.Fatalf("failed progress stream emitted frames: %s", joined)
	}
	if !strings.Contains(joined, `"status":"completed"`) {
		t.Fatalf("terminal request frame missing after progress failure: %s", joined)
	}
}

func containsLine(lines []string, want string) bool {
	for _, line := range lines {
		if line == want {
			return true
		}
	}
	return false
}
