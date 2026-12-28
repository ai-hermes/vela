package stream

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/redis/go-redis/v9"
)

type Message struct {
	ID     string
	Values map[string]any
}

type Redis struct {
	client   *redis.Client
	stream   string
	group    string
	consumer string
}

func Open(ctx context.Context, addr, password string, db int, stream, group, consumer string) (*Redis, error) {
	client := redis.NewClient(&redis.Options{
		Addr: addr, Password: password, DB: db,
		DialTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 5 * time.Second,
	})
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("ping Redis: %w", err)
	}
	r := &Redis{client: client, stream: stream, group: group, consumer: consumer}
	if err := r.ensureGroup(ctx); err != nil {
		_ = client.Close()
		return nil, err
	}
	return r, nil
}

func (r *Redis) ensureGroup(ctx context.Context) error {
	// The relay may have already recreated the stream. Start at 0 so the
	// group can read entries published before the group was restored.
	err := r.client.XGroupCreateMkStream(ctx, r.stream, r.group, "0").Err()
	if err == nil || redis.HasErrorPrefix(err, "BUSYGROUP") {
		return nil
	}
	return fmt.Errorf("create Redis consumer group: %w", err)
}

func (r *Redis) Close() error { return r.client.Close() }

func (r *Redis) Publish(ctx context.Context, event domain.OutboxEvent) (string, error) {
	return r.client.XAdd(ctx, &redis.XAddArgs{
		Stream: r.stream,
		Values: map[string]any{
			"outbox_id":    event.ID,
			"aggregate_id": event.AggregateID.String(),
			"event_type":   event.EventType,
		},
	}).Result()
}

func (r *Redis) MissingQueuedDispatches(ctx context.Context, candidates []domain.DispatchRecoveryCandidate) ([]int64, error) {
	const legacyScanLimit = 1000
	pipe := r.client.Pipeline()
	var legacy *redis.XMessageSliceCmd
	probes := make(map[string]*redis.XMessageSliceCmd, len(candidates))
	for _, candidate := range candidates {
		id := candidate.StreamEntryID
		if id == "" {
			if legacy == nil {
				legacy = pipe.XRangeN(ctx, r.stream, "-", "+", legacyScanLimit+1)
			}
		} else if probes[id] == nil {
			probes[id] = pipe.XRangeN(ctx, r.stream, id, id, 1)
		}
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("check queued Redis entries: %w", err)
	}
	var legacyPresent map[string]bool
	if legacy != nil && len(legacy.Val()) <= legacyScanLimit {
		legacyPresent = make(map[string]bool, len(legacy.Val()))
		for _, entry := range legacy.Val() {
			if requestID, ok := entry.Values["aggregate_id"].(string); ok {
				legacyPresent[requestID] = true
			}
		}
	}
	var missing []int64
	for _, candidate := range candidates {
		requestID := candidate.RequestPK.String()
		if candidate.StreamEntryID == "" {
			if legacyPresent != nil && !legacyPresent[requestID] {
				missing = append(missing, candidate.OutboxID)
			}
			continue
		}
		entries := probes[candidate.StreamEntryID].Val()
		if len(entries) == 0 || entries[0].Values["aggregate_id"] != requestID {
			missing = append(missing, candidate.OutboxID)
		}
	}
	return missing, nil
}

func (r *Redis) Read(ctx context.Context, block time.Duration, count int64) ([]Message, error) {
	streams, err := r.client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: r.group, Consumer: r.consumer,
		Streams: []string{r.stream, ">"}, Count: count, Block: block,
	}).Result()
	if redis.HasErrorPrefix(err, "NOGROUP") {
		return nil, r.ensureGroup(ctx)
	}
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return flatten(streams), nil
}

func (r *Redis) Claim(ctx context.Context, minIdle time.Duration, start string, count int64) ([]Message, string, error) {
	messages, next, err := r.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream: r.stream, Group: r.group, Consumer: r.consumer,
		MinIdle: minIdle, Start: start, Count: count,
	}).Result()
	if redis.HasErrorPrefix(err, "NOGROUP") {
		return nil, "0-0", r.ensureGroup(ctx)
	}
	if errors.Is(err, redis.Nil) {
		return nil, "0-0", nil
	}
	if err != nil {
		return nil, start, err
	}
	result := make([]Message, 0, len(messages))
	for _, message := range messages {
		result = append(result, Message{ID: message.ID, Values: message.Values})
	}
	return result, next, nil
}

func (r *Redis) Ack(ctx context.Context, id string) error {
	return r.client.XAck(ctx, r.stream, r.group, id).Err()
}

func flatten(streams []redis.XStream) []Message {
	var result []Message
	for _, stream := range streams {
		for _, message := range stream.Messages {
			result = append(result, Message{ID: message.ID, Values: message.Values})
		}
	}
	return result
}
