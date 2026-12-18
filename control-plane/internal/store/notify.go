package store

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const requestNotifyChannel = "vela_requests"

// notifyHub fans PostgreSQL request notifications out to in-process SSE
// subscribers keyed by request id. Subscriptions receive coalesced wake-up
// signals; the consumer re-reads the row to observe the latest state.
type notifyHub struct {
	mu   sync.Mutex
	subs map[uuid.UUID]map[*notifySub]struct{}
}

type notifySub struct {
	ch chan struct{}
}

func newNotifyHub() *notifyHub {
	return &notifyHub{subs: make(map[uuid.UUID]map[*notifySub]struct{})}
}

func (h *notifyHub) subscribe(id uuid.UUID) *notifySub {
	sub := &notifySub{ch: make(chan struct{}, 1)}
	h.mu.Lock()
	defer h.mu.Unlock()
	set := h.subs[id]
	if set == nil {
		set = make(map[*notifySub]struct{})
		h.subs[id] = set
	}
	set[sub] = struct{}{}
	return sub
}

func (h *notifyHub) unsubscribe(id uuid.UUID, sub *notifySub) {
	h.mu.Lock()
	defer h.mu.Unlock()
	set := h.subs[id]
	if set == nil {
		return
	}
	delete(set, sub)
	if len(set) == 0 {
		delete(h.subs, id)
	}
}

func (h *notifyHub) notify(id uuid.UUID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for sub := range h.subs[id] {
		select {
		case sub.ch <- struct{}{}:
		default:
		}
	}
}

// notifyAll wakes every subscriber, used after the listener connects or
// reconnects so streams re-check state that may have changed while it was
// disconnected.
func (h *notifyHub) notifyAll() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, set := range h.subs {
		for sub := range set {
			select {
			case sub.ch <- struct{}{}:
			default:
			}
		}
	}
}

func (h *notifyHub) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	total := 0
	for _, set := range h.subs {
		total += len(set)
	}
	return total
}

// SubscribeRequest registers a wake-up channel for changes to one request.
// The returned cancel function must be called when the stream ends.
func (s *Store) SubscribeRequest(id uuid.UUID) (<-chan struct{}, func()) {
	if s == nil || s.hub == nil {
		return make(chan struct{}), func() {}
	}
	sub := s.hub.subscribe(id)
	var once sync.Once
	cancel := func() {
		once.Do(func() { s.hub.unsubscribe(id, sub) })
	}
	return sub.ch, cancel
}

// ActiveRequestSubscriptions reports the number of active request notification
// subscriptions in this process (diagnostics and tests).
func (s *Store) ActiveRequestSubscriptions() int {
	if s == nil || s.hub == nil {
		return 0
	}
	return s.hub.count()
}

func (s *Store) runListener(ctx context.Context) {
	const (
		minBackoff = 100 * time.Millisecond
		maxBackoff = 5 * time.Second
	)
	backoff := minBackoff
	for ctx.Err() == nil {
		conn, err := pgx.ConnectConfig(ctx, s.listenerConfig)
		if err != nil {
			if !waitRetry(ctx, backoff) {
				return
			}
			backoff = nextBackoff(backoff, maxBackoff)
			continue
		}
		backoff = minBackoff
		_, err = conn.Exec(ctx, "LISTEN "+requestNotifyChannel)
		if err == nil {
			// Anything that changed between listener sessions is refreshed.
			s.hub.notifyAll()
			for {
				notification, waitErr := conn.WaitForNotification(ctx)
				if waitErr != nil {
					break
				}
				if id, parseErr := uuid.Parse(notification.Payload); parseErr == nil {
					s.hub.notify(id)
				}
			}
		}
		closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		_ = conn.Close(closeCtx)
		cancel()
		if ctx.Err() != nil {
			return
		}
		s.hub.notifyAll()
		if !waitRetry(ctx, backoff) {
			return
		}
		backoff = nextBackoff(backoff, maxBackoff)
	}
}

func waitRetry(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func nextBackoff(current, max time.Duration) time.Duration {
	next := current * 2
	if next > max {
		return max
	}
	return next
}
