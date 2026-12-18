package store

import (
	"testing"

	"github.com/google/uuid"
)

func receiveSignal(t *testing.T, ch <-chan struct{}, want bool, context string) {
	t.Helper()
	select {
	case <-ch:
		if !want {
			t.Fatalf("%s: unexpected notification", context)
		}
	default:
		if want {
			t.Fatalf("%s: expected notification", context)
		}
	}
}

func TestNotifyHubDispatchesByRequestIDAndUnsubscribes(t *testing.T) {
	hub := newNotifyHub()
	firstID := uuid.New()
	secondID := uuid.New()
	first := hub.subscribe(firstID)
	firstOther := hub.subscribe(firstID)
	second := hub.subscribe(secondID)
	if got := hub.count(); got != 3 {
		t.Fatalf("subscription count = %d, want 3", got)
	}

	hub.notify(firstID)
	receiveSignal(t, first.ch, true, "first subscriber")
	receiveSignal(t, firstOther.ch, true, "second subscriber for same request")
	receiveSignal(t, second.ch, false, "subscriber for another request")

	// Signals are coalesced while undrained.
	hub.notify(firstID)
	receiveSignal(t, first.ch, true, "coalesced signal")
	receiveSignal(t, first.ch, false, "no duplicate signal after drain")

	hub.unsubscribe(firstID, first)
	if got := hub.count(); got != 2 {
		t.Fatalf("subscription count after unsubscribe = %d, want 2", got)
	}
	hub.notify(firstID)
	receiveSignal(t, first.ch, false, "unsubscribed subscriber")
	receiveSignal(t, firstOther.ch, true, "remaining subscriber")

	hub.unsubscribe(firstID, firstOther)
	hub.unsubscribe(secondID, second)
	hub.unsubscribe(secondID, second) // idempotent
	if got := hub.count(); got != 0 {
		t.Fatalf("subscription count after all unsubscribe = %d, want 0", got)
	}
}

func TestNotifyHubNotifyAllWakesEverySubscriber(t *testing.T) {
	hub := newNotifyHub()
	first := hub.subscribe(uuid.New())
	second := hub.subscribe(uuid.New())
	hub.notifyAll()
	receiveSignal(t, first.ch, true, "first subscriber")
	receiveSignal(t, second.ch, true, "second subscriber")
}

func TestStoreSubscribeRequestCancelIsIdempotent(t *testing.T) {
	store := &Store{hub: newNotifyHub()}
	id := uuid.New()
	first, cancelFirst := store.SubscribeRequest(id)
	second, cancelSecond := store.SubscribeRequest(id)
	if got := store.ActiveRequestSubscriptions(); got != 2 {
		t.Fatalf("active subscriptions = %d, want 2", got)
	}
	store.hub.notify(id)
	receiveSignal(t, first, true, "first subscription")
	receiveSignal(t, second, true, "second subscription")

	cancelFirst()
	cancelFirst()
	if got := store.ActiveRequestSubscriptions(); got != 1 {
		t.Fatalf("active subscriptions after cancel = %d, want 1", got)
	}
	store.hub.notify(id)
	receiveSignal(t, first, false, "cancelled subscription")
	receiveSignal(t, second, true, "active subscription")

	cancelSecond()
	if got := store.ActiveRequestSubscriptions(); got != 0 {
		t.Fatalf("active subscriptions after all cancel = %d, want 0", got)
	}
}
