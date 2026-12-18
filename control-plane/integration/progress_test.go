//go:build integration

package integration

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
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/jackc/pgx/v5"
)

type progressResolver struct{ runtime actor.Runtime }

func (r progressResolver) Resolve(context.Context, domain.Request) (actor.Runtime, error) {
	return r.runtime, nil
}

type progressActor struct {
	frames []string
	closed chan struct{}
	once   sync.Once
}

func (a *progressActor) Ready(context.Context) error { return nil }

func (a *progressActor) Submit(context.Context, string, string, string) (actor.Submission, error) {
	return actor.Submission{}, errors.New("not used")
}

func (a *progressActor) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", errors.New("not used")
}

func (a *progressActor) Stream(ctx context.Context, submissionID int64) (io.ReadCloser, error) {
	if submissionID != 88 {
		return nil, errors.New("unexpected submission")
	}
	reader, writer := io.Pipe()
	go func() {
		defer writer.Close()
		for _, frame := range a.frames {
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
	return &progressBody{ReadCloser: reader, actor: a}, nil
}

type progressBody struct {
	io.ReadCloser
	actor *progressActor
}

func (b *progressBody) Close() error {
	err := b.ReadCloser.Close()
	b.actor.once.Do(func() { close(b.actor.closed) })
	return err
}

func TestEventsForwardsLiveProgressEndToEnd(t *testing.T) {
	ctx, db, _ := newRegistry(t)
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	request, created, err := db.CreateRequest(ctx, "integration", agentID, "progress-request", "default", "hello")
	if err != nil || !created {
		t.Fatalf("create request: created=%v err=%v", created, err)
	}
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx,
		`UPDATE vela.agent_requests SET status='admitted', actor_submission_id=88 WHERE id=$1`,
		request.ID); err != nil {
		t.Fatal(err)
	}

	runtime := &progressActor{
		frames: []string{
			"event: progress\ndata: {\"seq\":1,\"submissionId\":88,\"state\":\"running\",\"thinking\":\"plan\"}\n\n",
			"event: progress\ndata: {\"seq\":2,\"submissionId\":88,\"state\":\"running\",\"text\":\"hi\"}\n\n",
		},
		closed: make(chan struct{}),
	}
	server := httptest.NewServer(api.API{
		Store: db, Health: db, Resolver: progressResolver{runtime},
		EventPollInterval: 10 * time.Millisecond, HeartbeatInterval: time.Hour,
	}.Router())
	defer server.Close()

	httpCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	httpRequest, err := http.NewRequestWithContext(httpCtx, http.MethodGet,
		server.URL+"/v1/requests/"+request.ID.String()+"/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	httpRequest.Header.Set("Authorization", "Bearer "+testAPIToken)
	res, err := http.DefaultClient.Do(httpRequest)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d", res.StatusCode)
	}
	lines := make(chan string, 256)
	go func() {
		defer close(lines)
		scanner := bufio.NewScanner(res.Body)
		for scanner.Scan() {
			lines <- scanner.Text()
		}
	}()
	next := func() (string, bool) {
		select {
		case line, ok := <-lines:
			return line, ok
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for SSE line")
			return "", false
		}
	}

	var seen []string
	foundProgress := false
	for {
		line, ok := next()
		if !ok {
			t.Fatal("SSE closed before any progress frame")
		}
		seen = append(seen, line)
		if line == `data: {"seq":2,"submissionId":88,"state":"running","text":"hi"}` {
			foundProgress = true
			break
		}
	}
	if !foundProgress {
		t.Fatal("progress snapshot not forwarded")
	}
	if _, err := conn.Exec(ctx,
		`UPDATE vela.agent_requests SET status='completed', result=$2, updated_at=now() WHERE id=$1`,
		request.ID, `{"status":"done","answerEntry":{"model":[]}}`); err != nil {
		t.Fatal(err)
	}
	for {
		line, ok := next()
		if !ok {
			break
		}
		seen = append(seen, line)
	}
	joined := strings.Join(seen, "\n")
	if !strings.Contains(joined, `data: {"seq":1,"submissionId":88,"state":"running","thinking":"plan"}`) {
		t.Fatalf("first progress frame not forwarded verbatim: %s", joined)
	}
	if !strings.Contains(joined, "event: request") || !strings.Contains(joined, `"status":"completed"`) {
		t.Fatalf("terminal request frame missing: %s", joined)
	}
	progressAt := strings.Index(joined, `"seq":2`)
	terminalAt := strings.Index(joined, `"status":"completed"`)
	if progressAt < 0 || terminalAt < 0 || progressAt > terminalAt {
		t.Fatalf("progress must precede terminal request frame: %s", joined)
	}
	select {
	case <-runtime.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Actor progress stream was not closed on terminal state")
	}
}
