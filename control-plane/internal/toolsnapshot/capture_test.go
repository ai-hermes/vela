package toolsnapshot

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
)

type fakeSource struct {
	pages map[string]actor.ToolCallPage
	err   error
	calls []string
}

func (s *fakeSource) ToolCalls(_ context.Context, _ int64, _ int, cursor string) (actor.ToolCallPage, error) {
	s.calls = append(s.calls, cursor)
	if s.err != nil {
		return actor.ToolCallPage{}, s.err
	}
	page, ok := s.pages[cursor]
	if !ok {
		return actor.ToolCallPage{}, errors.New("unexpected cursor " + cursor)
	}
	return page, nil
}

func page(next string, records ...actor.ToolCallRecord) actor.ToolCallPage {
	result := actor.ToolCallPage{Tools: records}
	if next != "" {
		result.NextCursor = &next
	}
	return result
}

func record(name string) actor.ToolCallRecord {
	return actor.ToolCallRecord{CallID: "call-" + name, Name: name, Status: "done"}
}

func TestCaptureFollowsRuntimeCursorsInOrder(t *testing.T) {
	source := &fakeSource{pages: map[string]actor.ToolCallPage{
		"":         page("cursor-1", record("a"), record("b")),
		"cursor-1": page("", record("c")),
	}}
	captured, err := Capture(context.Background(), source, 7, 10, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if len(captured.Records) != 3 || captured.Records[0].Name != "a" || captured.Records[2].Name != "c" {
		t.Fatalf("records = %#v", captured.Records)
	}
	if captured.Truncated {
		t.Fatal("capture must not be truncated")
	}
	if len(source.calls) != 2 || source.calls[0] != "" || source.calls[1] != "cursor-1" {
		t.Fatalf("cursor calls = %#v", source.calls)
	}
}

func TestCaptureStopsAtRecordLimit(t *testing.T) {
	source := &fakeSource{pages: map[string]actor.ToolCallPage{
		"": page("more", record("a"), record("b"), record("c")),
	}}
	captured, err := Capture(context.Background(), source, 9, 2, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if len(captured.Records) != 2 || !captured.Truncated {
		t.Fatalf("records=%d truncated=%v, want 2 records and truncated", len(captured.Records), captured.Truncated)
	}
}

func TestCaptureStopsAtByteLimit(t *testing.T) {
	source := &fakeSource{pages: map[string]actor.ToolCallPage{
		"": page("", record("a"), record("b")),
	}}
	one, err := json.Marshal(record("a"))
	if err != nil {
		t.Fatal(err)
	}
	captured, err := Capture(context.Background(), source, 9, 2, int64(len(one)))
	if err != nil {
		t.Fatal(err)
	}
	if len(captured.Records) != 1 || !captured.Truncated {
		t.Fatalf("records=%d truncated=%v, want 1 record and truncated", len(captured.Records), captured.Truncated)
	}
}

func TestCaptureEmptyHistory(t *testing.T) {
	source := &fakeSource{pages: map[string]actor.ToolCallPage{"": page("")}}
	captured, err := Capture(context.Background(), source, 9, 10, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if len(captured.Records) != 0 || captured.Truncated {
		t.Fatalf("records=%d truncated=%v, want empty non-truncated snapshot", len(captured.Records), captured.Truncated)
	}
}

func TestCapturePropagatesRuntimeError(t *testing.T) {
	source := &fakeSource{err: errors.New("runtime down")}
	if _, err := Capture(context.Background(), source, 9, 10, 1<<20); err == nil {
		t.Fatal("expected runtime error")
	}
}

func TestCaptureRejectsNonTerminatingCursor(t *testing.T) {
	next := "same"
	source := &fakeSource{pages: map[string]actor.ToolCallPage{
		"":     page(next),
		"same": page(next),
	}}
	if _, err := Capture(context.Background(), source, 9, 1, 1<<20); err == nil {
		t.Fatal("expected pagination error")
	}
}

func TestCaptureHonorsContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	source := &fakeSource{pages: map[string]actor.ToolCallPage{"": page("")}}
	if _, err := Capture(ctx, source, 9, 10, 1<<20); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
}
