package api

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

// sseStream serializes writes to the client response from the polling loop,
// heartbeats, and the progress relay goroutine.
type sseStream struct {
	mu      sync.Mutex
	writer  io.Writer
	flusher httpFlusher
}

type httpFlusher interface {
	Flush()
}

func (s *sseStream) writeRequest(id string, request domain.Request) error {
	data, err := json.Marshal(presentRequestOptions(request, false, true))
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := fmt.Fprintf(s.writer, "id: %s\nevent: request\ndata: %s\n\n", id, data); err != nil {
		return err
	}
	s.flusher.Flush()
	return nil
}

func (s *sseStream) writeProgress(data json.RawMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := io.WriteString(s.writer, "event: progress\n"); err != nil {
		return err
	}
	// Forward the runtime JSON unchanged. Splitting on newlines keeps SSE
	// framing valid while preserving the exact payload bytes on reassembly.
	for _, line := range strings.Split(string(data), "\n") {
		if _, err := fmt.Fprintf(s.writer, "data: %s\n", line); err != nil {
			return err
		}
	}
	if _, err := io.WriteString(s.writer, "\n"); err != nil {
		return err
	}
	s.flusher.Flush()
	return nil
}

func (s *sseStream) keepalive() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := io.WriteString(s.writer, ": keepalive\n\n"); err != nil {
		return err
	}
	s.flusher.Flush()
	return nil
}

// consumeProgressStream reads an Actor SSE response and emits the raw data
// payload of every `event: progress` frame. Other event types and comments are
// ignored. A clean EOF is not an error.
func consumeProgressStream(reader io.Reader, emit func(json.RawMessage) error) error {
	buffered := bufio.NewReader(reader)
	eventName := ""
	var data []string
	dispatch := func() error {
		if eventName == "progress" && len(data) > 0 {
			payload := json.RawMessage(strings.Join(data, "\n"))
			if err := emit(payload); err != nil {
				return err
			}
		}
		eventName = ""
		data = data[:0]
		return nil
	}
	for {
		line, err := buffered.ReadString('\n')
		if len(line) > 0 {
			line = strings.TrimSuffix(line, "\n")
			line = strings.TrimSuffix(line, "\r")
			if line == "" {
				if err := dispatch(); err != nil {
					return err
				}
			} else if !strings.HasPrefix(line, ":") {
				field, value, found := strings.Cut(line, ":")
				if found && strings.HasPrefix(value, " ") {
					value = value[1:]
				}
				switch field {
				case "event":
					eventName = value
				case "data":
					data = append(data, value)
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

type progressStreamer interface {
	Stream(context.Context, int64) (io.ReadCloser, error)
}

// progressRelay forwards live progress snapshots from the Actor to one SSE
// client. It starts at most once per client connection and stops quietly when
// the Actor stream is unavailable.
type progressRelay struct {
	resolver actor.RequestResolver
	stream   *sseStream
	ctx      context.Context
	cancel   context.CancelFunc
	mu       sync.Mutex
	started  bool
	body     io.Closer
	done     chan struct{}
}

func newProgressRelay(parent context.Context, resolver actor.RequestResolver, stream *sseStream) *progressRelay {
	ctx, cancel := context.WithCancel(parent)
	return &progressRelay{
		resolver: resolver,
		stream:   stream,
		ctx:      ctx,
		cancel:   cancel,
		done:     make(chan struct{}),
	}
}

func (r *progressRelay) start(request domain.Request) {
	if r == nil || r.resolver == nil || request.ActorSubmissionID == nil || terminal(request.Status) {
		return
	}
	r.mu.Lock()
	if r.started {
		r.mu.Unlock()
		return
	}
	r.started = true
	r.mu.Unlock()
	submissionID := *request.ActorSubmissionID
	go r.run(request, submissionID)
}

func (r *progressRelay) run(request domain.Request, submissionID int64) {
	defer close(r.done)
	runtime, err := r.resolver.Resolve(r.ctx, request)
	if err != nil {
		if r.ctx.Err() == nil {
			slog.Default().Debug("resolve actor for progress stream", "request_id", request.ID, "error", err)
		}
		return
	}
	source, ok := runtime.(progressStreamer)
	if !ok {
		return
	}
	body, err := source.Stream(r.ctx, submissionID)
	if err != nil {
		if r.ctx.Err() == nil {
			slog.Default().Debug("open actor progress stream",
				"request_id", request.ID, "submission_id", submissionID, "error", err)
		}
		return
	}
	r.mu.Lock()
	if r.ctx.Err() != nil {
		r.mu.Unlock()
		_ = body.Close()
		return
	}
	r.body = body
	r.mu.Unlock()
	defer func() {
		_ = body.Close()
		r.mu.Lock()
		r.body = nil
		r.mu.Unlock()
	}()
	err = consumeProgressStream(body, func(data json.RawMessage) error {
		if r.ctx.Err() != nil {
			return r.ctx.Err()
		}
		return r.stream.writeProgress(data)
	})
	if err != nil && r.ctx.Err() == nil && !errors.Is(err, io.EOF) {
		slog.Default().Debug("actor progress stream ended",
			"request_id", request.ID, "submission_id", submissionID, "error", err)
	}
}

// stop cancels the Actor stream, closes its body if open, and waits for the
// relay goroutine to exit. It is safe to call more than once.
func (r *progressRelay) stop() {
	if r == nil {
		return
	}
	r.cancel()
	r.mu.Lock()
	started := r.started
	if r.body != nil {
		_ = r.body.Close()
		r.body = nil
	}
	r.mu.Unlock()
	if started {
		<-r.done
	}
}
