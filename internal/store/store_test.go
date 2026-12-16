package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/awaingold/tempo/internal/store"
	"github.com/awaingold/tempo/internal/testdb"
)

func newStore(t *testing.T) (*store.Store, func(suffix string) string) {
	t.Helper()
	pool := testdb.New(t)
	runID := func(suffix string) string {
		return fmt.Sprintf("%s-%s-%d", t.Name(), suffix, time.Now().UnixNano())
	}
	return store.New(pool), runID
}

func step(name string, ordinal int) store.NewEvent {
	return store.NewEvent{
		Type: store.EventStepCompleted,
		Payload: store.MustPayload(store.StepCompletedPayload{
			Name: name, Ordinal: ordinal, Attempt: 1, Result: json.RawMessage(`"ok"`),
		}),
	}
}

func TestCreateRunWritesRunStartedAndIsIdempotent(t *testing.T) {
	s, id := newStore(t)
	ctx := context.Background()
	runID := id("a")

	created, err := s.CreateRun(ctx, runID, "order", json.RawMessage(`{"n":1}`))
	if err != nil || !created {
		t.Fatalf("first CreateRun: created=%v err=%v", created, err)
	}
	// A retry of the same start request must not create a duplicate.
	created, err = s.CreateRun(ctx, runID, "order", json.RawMessage(`{"n":1}`))
	if err != nil || created {
		t.Fatalf("second CreateRun: created=%v err=%v (want created=false)", created, err)
	}

	evs, err := s.LoadEvents(ctx, runID)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 || evs[0].Seq != 1 || evs[0].Type != store.EventRunStarted {
		t.Fatalf("want exactly [RunStarted@1], got %+v", evs)
	}
}

func TestAppendAssignsConsecutiveSeqs(t *testing.T) {
	s, id := newStore(t)
	ctx := context.Background()
	runID := id("a")
	s.CreateRun(ctx, runID, "w", nil)

	last, err := s.AppendEvents(ctx, runID, 1, []store.NewEvent{step("a", 1), step("b", 2)})
	if err != nil || last != 3 {
		t.Fatalf("append: last=%d err=%v (want last=3)", last, err)
	}
	evs, _ := s.LoadEvents(ctx, runID)
	for i, e := range evs {
		if e.Seq != int64(i+1) {
			t.Fatalf("event %d has seq %d; history must be gapless", i, e.Seq)
		}
	}
}

func TestAppendWithStaleSeqIsRejected(t *testing.T) {
	s, id := newStore(t)
	ctx := context.Background()
	runID := id("a")
	s.CreateRun(ctx, runID, "w", nil)

	if _, err := s.AppendEvents(ctx, runID, 1, []store.NewEvent{step("a", 1)}); err != nil {
		t.Fatal(err)
	}
	// A second writer who still believes the log ends at seq 1.
	_, err := s.AppendEvents(ctx, runID, 1, []store.NewEvent{step("zombie", 1)})
	if !errors.Is(err, store.ErrConflict) {
		t.Fatalf("stale append: got %v, want ErrConflict", err)
	}
	// And nothing from the rejected writer may have been written.
	evs, _ := s.LoadEvents(ctx, runID)
	if len(evs) != 2 {
		t.Fatalf("history has %d events, want 2", len(evs))
	}
}

func TestAppendCannotSkipAhead(t *testing.T) {
	s, id := newStore(t)
	ctx := context.Background()
	runID := id("a")
	s.CreateRun(ctx, runID, "w", nil)

	// Claiming the log ends at 5 when it ends at 1 would leave a gap.
	_, err := s.AppendEvents(ctx, runID, 5, []store.NewEvent{step("a", 1)})
	if !errors.Is(err, store.ErrConflict) {
		t.Fatalf("got %v, want ErrConflict", err)
	}
}

func TestTerminalEventClosesRunAndFreezesLog(t *testing.T) {
	s, id := newStore(t)
	ctx := context.Background()
	runID := id("a")
	s.CreateRun(ctx, runID, "w", nil)

	done := store.NewEvent{
		Type:    store.EventRunCompleted,
		Payload: store.MustPayload(store.RunCompletedPayload{Result: json.RawMessage(`42`)}),
	}
	if _, err := s.AppendEvents(ctx, runID, 1, []store.NewEvent{done}); err != nil {
		t.Fatal(err)
	}

	run, err := s.GetRun(ctx, runID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != store.StatusCompleted || string(run.Result) != "42" || run.ClosedAt == nil {
		t.Fatalf("run not closed properly: %+v", run)
	}

	_, err = s.AppendEvents(ctx, runID, 2, []store.NewEvent{step("late", 1)})
	if !errors.Is(err, store.ErrRunClosed) {
		t.Fatalf("append to closed run: got %v, want ErrRunClosed", err)
	}
}

func TestTerminalEventMustBeLastInBatch(t *testing.T) {
	s, id := newStore(t)
	ctx := context.Background()
	runID := id("a")
	s.CreateRun(ctx, runID, "w", nil)

	done := store.NewEvent{Type: store.EventRunCompleted, Payload: store.MustPayload(store.RunCompletedPayload{})}
	_, err := s.AppendEvents(ctx, runID, 1, []store.NewEvent{done, step("after", 1)})
	if !errors.Is(err, store.ErrBadBatch) {
		t.Fatalf("got %v, want ErrBadBatch", err)
	}
}

// The "events are never updated or deleted" rule is enforced by a DB trigger,
// so even a buggy or malicious query can't rewrite history.
func TestEventsAreImmutable(t *testing.T) {
	pool := newPool(t)
	s := store.New(pool)
	ctx := context.Background()
	runID := fmt.Sprintf("%s-%d", t.Name(), time.Now().UnixNano())
	s.CreateRun(ctx, runID, "w", nil)

	if _, err := pool.Exec(ctx, `UPDATE events SET type = 'Tampered' WHERE run_id = $1`, runID); err == nil {
		t.Fatal("UPDATE on events succeeded; trigger is not protecting the log")
	}
	if _, err := pool.Exec(ctx, `DELETE FROM events WHERE run_id = $1`, runID); err == nil {
		t.Fatal("DELETE on events succeeded; trigger is not protecting the log")
	}
}

func TestMigrateIsIdempotent(t *testing.T) {
	pool := newPool(t) // already migrated once by the helper
	if err := store.Migrate(context.Background(), pool); err != nil {
		t.Fatalf("second Migrate: %v", err)
	}
}
