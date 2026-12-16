// Package tempo is the workflow SDK: the API that workflow authors write against.
package tempo

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/awaingold/tempo/internal/store"
)

// EventStore is what the runner needs from persistence: read a run's history,
// append to it. Postgres (internal/store) implements it today. In milestone 2
// an HTTP client talking to the engine server will implement it instead, and
// the replay code below won't change at all.
//
// Defining the interface here, where it's used, also lets tests wrap the real
// store to inject faults ("crash on the 3rd append").
type EventStore interface {
	LoadEvents(ctx context.Context, runID string) ([]store.Event, error)
	AppendEvents(ctx context.Context, runID string, expectedLastSeq int64, events []store.NewEvent) (int64, error)
}

// StepError is the error a workflow sees when a step fails. The SAME type and
// message are produced whether the step failed just now or failed on a previous
// execution and is being replayed, so workflow code behaves identically either way.
type StepError struct {
	Name    string
	Message string
	Attempt int
}

func (e *StepError) Error() string {
	return fmt.Sprintf("step %q failed (attempt %d): %s", e.Name, e.Attempt, e.Message)
}

// NonDeterminismError means the workflow code no longer matches the recorded
// history, e.g. it was changed between deploys while a run was in flight.
type NonDeterminismError struct {
	RunID  string
	Detail string
}

func (e *NonDeterminismError) Error() string {
	return fmt.Sprintf("non-determinism detected in run %q: %s", e.RunID, e.Detail)
}

// PanicError wraps a panic that escaped from workflow code.
type PanicError struct {
	Value any
	Stack []byte
}

func (e *PanicError) Error() string { return fmt.Sprintf("workflow panicked: %v", e.Value) }

// halt is the sentinel we panic with to unwind the user's workflow function
// immediately, from deep inside a call like Step. The runner recovers it.
//
// Why a panic? Go has no other way to abort an arbitrary caller's stack. We
// can't just return an error from Step: the user might ignore it
// (`v, _ := Step(...)`) and carry on, which would be wrong after, say, a
// failed history write. Temporal's Go SDK uses the same trick.
type halt struct{ err error }

// Context is passed to every workflow function. It's the workflow's only
// legitimate window onto the outside world.
//
// DETERMINISM RULES for workflow code. The function is re-executed from the top
// every time the run is resumed, and must make the same sequence of Step calls
// each time. So workflow code must NOT:
//   - read the clock, random numbers, env vars or files directly
//   - talk to the network or database directly
//   - spawn goroutines that call Step (a Context is single-threaded)
//   - iterate over a map and call Step in the loop (map order is random)
//
// Anything non-deterministic belongs inside a Step, whose result is recorded
// once and replayed forever after.
type Context struct {
	std     context.Context
	runID   string
	store   EventStore
	history []store.Event // events to replay, in order
	cursor  int           // index of the next history event to consume
	lastSeq int64         // seq of the last event in the log (for optimistic concurrency)

	stepOrdinal int // how many Step calls have been made so far in this execution
}

// RunID returns this run's ID.
func (c *Context) RunID() string { return c.runID }

// StepInfo is handed to every step function.
type StepInfo struct {
	RunID   string
	Name    string
	Ordinal int // 1-based position of this Step call within the run
	Attempt int // always 1 until retries arrive in milestone 3

	// IdempotencyKey is stable across re-executions of the same step. If a
	// worker crashes after a step's side effect but before its result is
	// recorded, the step runs again with the SAME key, so a downstream system
	// (Stripe, a warehouse API, ...) can deduplicate it.
	//
	// It includes Ordinal, not just Name, because the same step name can be
	// called repeatedly (e.g. in a loop) and each call is a distinct operation.
	IdempotencyKey string
}

// Step runs fn as a durable step named name, and returns its result.
//
//   - First time through: fn runs, its outcome is appended to the history, and
//     only then does Step return.
//   - On replay: the recorded outcome is returned and fn is NOT called.
//
// Guarantee: a step's completion is recorded once. But fn itself is AT LEAST
// ONCE: a crash after fn's side effect and before the record is written means
// fn runs again on resume. Use info.IdempotencyKey to make that safe.
//
// (Step is a function rather than a method, as in ctx.Step(...), because Go
// does not allow methods to have their own type parameters, and we want a
// typed result.)
func Step[T any](c *Context, name string, fn func(ctx context.Context, info StepInfo) (T, error)) (T, error) {
	var zero T
	c.stepOrdinal++
	ordinal := c.stepOrdinal

	// ---- Replay path: history already has the outcome of this step. ----
	if c.cursor < len(c.history) {
		ev := c.history[c.cursor]
		switch ev.Type {
		case store.EventStepCompleted:
			var p store.StepCompletedPayload
			if err := json.Unmarshal(ev.Payload, &p); err != nil {
				panic(halt{fmt.Errorf("corrupt StepCompleted at seq %d: %w", ev.Seq, err)})
			}
			if p.Name != name {
				panic(halt{c.mismatch(ordinal, name, ev)})
			}
			var v T
			if err := json.Unmarshal(p.Result, &v); err != nil {
				panic(halt{fmt.Errorf("decode recorded result of step %q (seq %d) into %T: %w", name, ev.Seq, v, err)})
			}
			c.cursor++
			return v, nil

		case store.EventStepFailed:
			var p store.StepFailedPayload
			if err := json.Unmarshal(ev.Payload, &p); err != nil {
				panic(halt{fmt.Errorf("corrupt StepFailed at seq %d: %w", ev.Seq, err)})
			}
			if p.Name != name {
				panic(halt{c.mismatch(ordinal, name, ev)})
			}
			c.cursor++
			return zero, &StepError{Name: p.Name, Message: p.Error, Attempt: p.Attempt}

		default:
			panic(halt{c.mismatch(ordinal, name, ev)})
		}
	}

	// ---- Live path: new territory, actually do the work. ----
	if err := c.std.Err(); err != nil { // shutting down: don't start new side effects
		panic(halt{err})
	}

	info := StepInfo{
		RunID:          c.runID,
		Name:           name,
		Ordinal:        ordinal,
		Attempt:        1,
		IdempotencyKey: fmt.Sprintf("%s/%d-%s/%d", c.runID, ordinal, name, 1),
	}
	value, stepErr := callStep(c.std, info, fn)

	// A cancelled context isn't a business failure; the worker is being told to
	// stop. Recording "context canceled" as a permanent StepFailed would be a
	// bug, so unwind WITHOUT recording. The step will simply run again on resume.
	if stepErr != nil && c.std.Err() != nil {
		panic(halt{c.std.Err()})
	}

	var (
		ev  store.NewEvent
		out T
	)
	if stepErr == nil {
		// Round-trip the result through JSON so the value we hand to the workflow
		// right now is byte-for-byte what it will receive on every future replay.
		// (Without this, a type that doesn't survive JSON, such as a struct with
		// unexported fields, would behave differently live vs replayed.)
		raw, err := json.Marshal(value)
		if err == nil {
			err = json.Unmarshal(raw, &out)
		}
		if err != nil {
			stepErr = fmt.Errorf("step result is not JSON round-trippable: %w", err)
		} else {
			ev = store.NewEvent{
				Type: store.EventStepCompleted,
				Payload: store.MustPayload(store.StepCompletedPayload{
					Name: name, Ordinal: ordinal, Attempt: info.Attempt, Result: raw,
				}),
			}
		}
	}
	if stepErr != nil {
		ev = store.NewEvent{
			Type: store.EventStepFailed,
			Payload: store.MustPayload(store.StepFailedPayload{
				Name: name, Ordinal: ordinal, Attempt: info.Attempt, Error: stepErr.Error(),
			}),
		}
	}

	// Record the outcome BEFORE letting the workflow see it. If this fails, we
	// unwind: carrying on without a durable record would break the guarantee.
	newLast, err := c.store.AppendEvents(c.std, c.runID, c.lastSeq, []store.NewEvent{ev})
	if err != nil {
		panic(halt{fmt.Errorf("record outcome of step %q: %w", name, err)})
	}
	c.lastSeq = newLast

	if stepErr != nil {
		return zero, &StepError{Name: name, Message: stepErr.Error(), Attempt: info.Attempt}
	}
	return out, nil
}

// callStep invokes the user's step function, converting a panic inside it into
// an ordinary step error (and therefore a recorded StepFailed).
func callStep[T any](ctx context.Context, info StepInfo, fn func(context.Context, StepInfo) (T, error)) (v T, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic in step: %v", r)
		}
	}()
	return fn(ctx, info)
}

func (c *Context) mismatch(ordinal int, calledStep string, got store.Event) error {
	return &NonDeterminismError{
		RunID: c.runID,
		Detail: fmt.Sprintf(
			"workflow code called step %q as its call #%d, but history (seq %d) recorded a %s event%s",
			calledStep, ordinal, got.Seq, got.Type, recordedName(got)),
	}
}

func recordedName(ev store.Event) string {
	var p struct {
		Name string `json:"name"`
	}
	if json.Unmarshal(ev.Payload, &p) == nil && p.Name != "" {
		return fmt.Sprintf(" for step %q", p.Name)
	}
	return ""
}
