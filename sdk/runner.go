package tempo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime/debug"

	"github.com/awaingold/tempo/internal/store"
)

// ErrUnknownWorkflow: the run's workflow type isn't registered in this process.
var ErrUnknownWorkflow = errors.New("tempo: workflow type not registered")

// ---------------------------------------------------------------------------
// Registry
// ---------------------------------------------------------------------------

// workflowFunc is the untyped form the runner works with: JSON in, JSON out.
type workflowFunc func(c *Context, input json.RawMessage) (json.RawMessage, error)

// Registry maps workflow type names to Go functions.
type Registry struct {
	m map[string]workflowFunc
}

func NewRegistry() *Registry { return &Registry{m: map[string]workflowFunc{}} }

// Register adds a workflow. The generics give workflow authors typed input and
// output (`func(*Context, Order) (Receipt, error)`) while the engine itself
// only ever handles JSON. Registering the same name twice is a startup bug, so
// it panics.
func Register[In, Out any](r *Registry, name string, fn func(c *Context, in In) (Out, error)) {
	if _, dup := r.m[name]; dup {
		panic("tempo: workflow registered twice: " + name)
	}
	r.m[name] = func(c *Context, raw json.RawMessage) (json.RawMessage, error) {
		var in In
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &in); err != nil {
				return nil, fmt.Errorf("decode workflow input: %w", err)
			}
		}
		out, err := fn(c, in)
		if err != nil {
			return nil, err
		}
		b, err := json.Marshal(out)
		if err != nil {
			return nil, fmt.Errorf("encode workflow result: %w", err)
		}
		return b, nil
	}
}

// ---------------------------------------------------------------------------
// Runner
// ---------------------------------------------------------------------------

// Outcome is how a run ended (as far as workflow logic is concerned).
type Outcome struct {
	Status store.RunStatus // completed or failed
	Result json.RawMessage // set when completed
	Error  string          // set when failed
}

// Runner executes workflow runs against an EventStore.
//
// Milestone 1 runs everything in-process. In milestone 2 the same Runner will
// sit inside a remote worker: it will receive a leased task from the server
// and its EventStore will be an HTTP client.
type Runner struct {
	store    EventStore
	registry *Registry
}

func NewRunner(s EventStore, r *Registry) *Runner {
	return &Runner{store: s, registry: r}
}

// Run drives one run as far as it can go in this process.
//
// Return values, and why they're split this way:
//   - (*Outcome, nil):  the workflow reached a terminal state (possibly "failed"
//     because the workflow function returned an error; that's a *business*
//     outcome, not an engine problem). Calling Run again on a closed run is a
//     harmless no-op that returns the same Outcome.
//   - (nil, error):     something stopped execution without finishing the run:
//     a store failure, optimistic-concurrency conflict, cancelled ctx,
//     non-determinism, or a panic. The run stays open and can be resumed by
//     calling Run again; that IS crash recovery.
func (r *Runner) Run(ctx context.Context, runID string) (*Outcome, error) {
	history, err := r.store.LoadEvents(ctx, runID)
	if err != nil {
		return nil, err
	}

	// The log describes itself: event #1 says which workflow and what input.
	if history[0].Type != store.EventRunStarted {
		return nil, fmt.Errorf("run %q: first event is %s, want RunStarted", runID, history[0].Type)
	}
	var started store.RunStartedPayload
	if err := json.Unmarshal(history[0].Payload, &started); err != nil {
		return nil, fmt.Errorf("run %q: corrupt RunStarted: %w", runID, err)
	}

	// Already finished? Report the recorded outcome; execute nothing.
	if out := closedOutcome(history[len(history)-1]); out != nil {
		return out, nil
	}

	wf, ok := r.registry.m[started.WorkflowType]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownWorkflow, started.WorkflowType)
	}

	c := &Context{
		std:     ctx,
		runID:   runID,
		store:   r.store,
		history: history,
		cursor:  1, // event #1 (RunStarted) is the input, not a command
		lastSeq: history[len(history)-1].Seq,
	}

	result, wfErr, haltErr := execute(wf, c, started.Input)
	if haltErr != nil {
		return nil, haltErr
	}

	// The code returned, but did history contain events it never asked for?
	// E.g. history says "step A, step B" but new code only does step A.
	if c.cursor != len(c.history) {
		return nil, &NonDeterminismError{
			RunID: runID,
			Detail: fmt.Sprintf("workflow finished after consuming %d of %d history events; "+
				"history (seq %d, %s) has work the code no longer performs",
				c.cursor, len(c.history), c.history[c.cursor].Seq, c.history[c.cursor].Type),
		}
	}

	var terminal store.NewEvent
	var outcome Outcome
	if wfErr != nil {
		terminal = store.NewEvent{
			Type:    store.EventRunFailed,
			Payload: store.MustPayload(store.RunFailedPayload{Error: wfErr.Error()}),
		}
		outcome = Outcome{Status: store.StatusFailed, Error: wfErr.Error()}
	} else {
		terminal = store.NewEvent{
			Type:    store.EventRunCompleted,
			Payload: store.MustPayload(store.RunCompletedPayload{Result: result}),
		}
		outcome = Outcome{Status: store.StatusCompleted, Result: result}
	}
	if _, err := r.store.AppendEvents(ctx, runID, c.lastSeq, []store.NewEvent{terminal}); err != nil {
		return nil, fmt.Errorf("record outcome of run %q: %w", runID, err)
	}
	return &outcome, nil
}

// execute runs the workflow function and sorts out the three ways it can end:
// returning normally, returning an error, or unwinding via panic.
func execute(wf workflowFunc, c *Context, input json.RawMessage) (result json.RawMessage, wfErr error, haltErr error) {
	defer func() {
		if p := recover(); p != nil {
			if h, ok := p.(halt); ok {
				haltErr = h.err // deliberate unwind from Step
				return
			}
			// A genuine panic in workflow code. Don't fail the run permanently:
			// it may be a bug a redeploy fixes. Surface it and leave the run open.
			haltErr = &PanicError{Value: p, Stack: debug.Stack()}
		}
	}()
	result, wfErr = wf(c, input)
	return
}

// closedOutcome returns the Outcome if ev is a terminal event, else nil.
func closedOutcome(ev store.Event) *Outcome {
	switch ev.Type {
	case store.EventRunCompleted:
		var p store.RunCompletedPayload
		_ = json.Unmarshal(ev.Payload, &p)
		return &Outcome{Status: store.StatusCompleted, Result: p.Result}
	case store.EventRunFailed:
		var p store.RunFailedPayload
		_ = json.Unmarshal(ev.Payload, &p)
		return &Outcome{Status: store.StatusFailed, Error: p.Error}
	}
	return nil
}
