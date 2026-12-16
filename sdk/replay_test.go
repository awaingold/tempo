package tempo_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/awaingold/tempo/internal/store"
	"github.com/awaingold/tempo/internal/testdb"
	tempo "github.com/awaingold/tempo/sdk"
)

// ---------------------------------------------------------------------------
// Test harness
// ---------------------------------------------------------------------------

var errSimulatedCrash = errors.New("simulated crash")

// crashingStore wraps the real store and "kills the process" at the Nth
// AppendEvents call: that append never reaches the database and an error comes
// back, exactly as if the worker had died the instant before the write.
// Anything the workflow did before that call (like a step's side effect) has
// already happened, which is the dangerous window we want to test.
type crashingStore struct {
	inner         tempo.EventStore
	mu            sync.Mutex
	appends       int
	crashOnAppend int // 1-based; 0 = never crash
}

func (s *crashingStore) LoadEvents(ctx context.Context, id string) ([]store.Event, error) {
	return s.inner.LoadEvents(ctx, id)
}

func (s *crashingStore) AppendEvents(ctx context.Context, id string, expected int64, evs []store.NewEvent) (int64, error) {
	s.mu.Lock()
	s.appends++
	n := s.appends
	s.mu.Unlock()
	if n == s.crashOnAppend {
		return 0, errSimulatedCrash
	}
	return s.inner.AppendEvents(ctx, id, expected, evs)
}

// counters records how many times each step's *side effect* actually ran.
type counters struct {
	mu sync.Mutex
	n  map[string]int
}

func newCounters() *counters { return &counters{n: map[string]int{}} }

func (c *counters) hit(name string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n[name]++
	return c.n[name]
}

func (c *counters) get(name string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n[name]
}

type env struct {
	t     *testing.T
	store *store.Store
	ctx   context.Context
}

func newEnv(t *testing.T) *env {
	return &env{t: t, store: store.New(testdb.New(t)), ctx: context.Background()}
}

func (e *env) startRun(workflowType string, input any) string {
	e.t.Helper()
	id := fmt.Sprintf("%s-%d", e.t.Name(), time.Now().UnixNano())
	raw, _ := json.Marshal(input)
	if _, err := e.store.CreateRun(e.ctx, id, workflowType, raw); err != nil {
		e.t.Fatal(err)
	}
	return id
}

func (e *env) runner(reg *tempo.Registry, crashOnAppend int) *tempo.Runner {
	return tempo.NewRunner(&crashingStore{inner: e.store, crashOnAppend: crashOnAppend}, reg)
}

func (e *env) eventTypes(runID string) []store.EventType {
	e.t.Helper()
	evs, err := e.store.LoadEvents(e.ctx, runID)
	if err != nil {
		e.t.Fatal(err)
	}
	var out []store.EventType
	for i, ev := range evs {
		if ev.Seq != int64(i+1) {
			e.t.Fatalf("history not gapless: event %d has seq %d", i, ev.Seq)
		}
		out = append(out, ev.Type)
	}
	return out
}

// threeSteps is the workhorse workflow: three steps, each returning how many
// times its side effect has run so far. That lets us tell "replayed from the
// log" (old value) apart from "executed again" (new value).
func threeSteps(ctr *counters) *tempo.Registry {
	reg := tempo.NewRegistry()
	tempo.Register(reg, "three-steps", func(c *tempo.Context, _ struct{}) ([]int, error) {
		var out []int
		for _, name := range []string{"a", "b", "c"} {
			name := name
			v, err := tempo.Step(c, name, func(context.Context, tempo.StepInfo) (int, error) {
				return ctr.hit(name), nil
			})
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, nil
	})
	return reg
}

// ---------------------------------------------------------------------------
// Milestone 1's "done when": crash mid-run, a fresh runner resumes it, and
// completed steps are not re-run.
// ---------------------------------------------------------------------------

func TestCrashAndResume(t *testing.T) {
	e := newEnv(t)
	ctr := newCounters()
	reg := threeSteps(ctr)
	runID := e.startRun("three-steps", struct{}{})

	// Appends happen in this order: step a (#1), step b (#2), step c (#3),
	// RunCompleted (#4). Crashing on #3 means step c's side effect HAS run but
	// its result was never recorded: the worst moment to die.
	_, err := e.runner(reg, 3).Run(e.ctx, runID)
	if !errors.Is(err, errSimulatedCrash) {
		t.Fatalf("first run: got err=%v, want the simulated crash", err)
	}

	// The log holds exactly the work that was durably recorded before the crash.
	want := []store.EventType{store.EventRunStarted, store.EventStepCompleted, store.EventStepCompleted}
	if got := e.eventTypes(runID); !reflect.DeepEqual(got, want) {
		t.Fatalf("history after crash = %v, want %v", got, want)
	}
	if run, _ := e.store.GetRun(e.ctx, runID); run.Status != store.StatusRunning {
		t.Fatalf("run status after crash = %s, want running", run.Status)
	}

	// A brand-new runner (think: a different worker process) picks it up.
	out, err := e.runner(reg, 0).Run(e.ctx, runID)
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if out.Status != store.StatusCompleted {
		t.Fatalf("resume outcome = %+v, want completed", out)
	}

	// Steps a and b were replayed from the log: their side effects ran ONCE.
	// Step c ran twice. That's the honest at-least-once guarantee.
	if ctr.get("a") != 1 || ctr.get("b") != 1 || ctr.get("c") != 2 {
		t.Fatalf("side-effect counts a=%d b=%d c=%d, want 1,1,2", ctr.get("a"), ctr.get("b"), ctr.get("c"))
	}
	// And the recorded values came back from the log, not from re-execution.
	if string(out.Result) != "[1,1,2]" {
		t.Fatalf("result = %s, want [1,1,2]", out.Result)
	}

	want = []store.EventType{
		store.EventRunStarted, store.EventStepCompleted, store.EventStepCompleted,
		store.EventStepCompleted, store.EventRunCompleted,
	}
	if got := e.eventTypes(runID); !reflect.DeepEqual(got, want) {
		t.Fatalf("final history = %v, want %v", got, want)
	}
	if run, _ := e.store.GetRun(e.ctx, runID); run.Status != store.StatusCompleted {
		t.Fatalf("final run status = %s, want completed", run.Status)
	}
}

// Running a finished run again must not execute anything.
func TestRunningAClosedRunIsANoOp(t *testing.T) {
	e := newEnv(t)
	ctr := newCounters()
	reg := threeSteps(ctr)
	runID := e.startRun("three-steps", struct{}{})

	first, err := e.runner(reg, 0).Run(e.ctx, runID)
	if err != nil {
		t.Fatal(err)
	}
	second, err := e.runner(reg, 0).Run(e.ctx, runID)
	if err != nil {
		t.Fatal(err)
	}
	// Compare as JSON *values*: Postgres jsonb normalizes whitespace and key
	// order, so the second outcome (read back from the log) isn't byte-identical.
	var a, b any
	json.Unmarshal(first.Result, &a)
	json.Unmarshal(second.Result, &b)
	if !reflect.DeepEqual(a, b) || first.Status != second.Status {
		t.Fatalf("outcomes differ: %+v vs %+v", first, second)
	}
	if ctr.get("a") != 1 || ctr.get("b") != 1 || ctr.get("c") != 1 {
		t.Fatal("steps re-ran on an already completed run")
	}
	if n := len(e.eventTypes(runID)); n != 5 {
		t.Fatalf("history grew to %d events, want 5", n)
	}
}

// ---------------------------------------------------------------------------
// Failures
// ---------------------------------------------------------------------------

// A failed step is history too: on resume it must not be retried (retries are
// an explicit policy in milestone 3), and the workflow must see the same error.
func TestFailedStepIsRecordedAndReplayedIdentically(t *testing.T) {
	e := newEnv(t)
	ctr := newCounters()
	var seen []string

	reg := tempo.NewRegistry()
	tempo.Register(reg, "handles-failure", func(c *tempo.Context, _ struct{}) (string, error) {
		_, err := tempo.Step(c, "bad", func(context.Context, tempo.StepInfo) (int, error) {
			ctr.hit("bad")
			return 0, errors.New("card declined")
		})
		var se *tempo.StepError
		if !errors.As(err, &se) {
			return "", fmt.Errorf("expected *StepError, got %T: %v", err, err)
		}
		seen = append(seen, err.Error())

		// Workflow recovers by taking a fallback path.
		if _, err := tempo.Step(c, "fallback", func(context.Context, tempo.StepInfo) (int, error) {
			ctr.hit("fallback")
			return 1, nil
		}); err != nil {
			return "", err
		}
		return "recovered", nil
	})
	runID := e.startRun("handles-failure", struct{}{})

	// Appends: StepFailed (#1), fallback completed (#2). Crash on #2.
	if _, err := e.runner(reg, 2).Run(e.ctx, runID); !errors.Is(err, errSimulatedCrash) {
		t.Fatalf("want simulated crash, got %v", err)
	}
	out, err := e.runner(reg, 0).Run(e.ctx, runID)
	if err != nil || out.Status != store.StatusCompleted {
		t.Fatalf("resume: out=%+v err=%v", out, err)
	}

	if ctr.get("bad") != 1 {
		t.Fatalf("failed step ran %d times; it must not be re-executed on replay", ctr.get("bad"))
	}
	if len(seen) != 2 || seen[0] != seen[1] {
		t.Fatalf("workflow saw different errors live vs replayed: %q", seen)
	}
}

// A workflow function returning an error is a business outcome: the run is
// closed as "failed", not left hanging.
func TestWorkflowErrorFailsTheRun(t *testing.T) {
	e := newEnv(t)
	reg := tempo.NewRegistry()
	tempo.Register(reg, "always-fails", func(c *tempo.Context, _ struct{}) (int, error) {
		return 0, errors.New("business rule violated")
	})
	runID := e.startRun("always-fails", struct{}{})

	out, err := e.runner(reg, 0).Run(e.ctx, runID)
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != store.StatusFailed || out.Error != "business rule violated" {
		t.Fatalf("outcome = %+v", out)
	}
	run, _ := e.store.GetRun(e.ctx, runID)
	if run.Status != store.StatusFailed || run.Error != "business rule violated" {
		t.Fatalf("run row = %+v", run)
	}
}

// ---------------------------------------------------------------------------
// Determinism
// ---------------------------------------------------------------------------

// Deploy new code that disagrees with an in-flight run's history: must be
// detected loudly, not silently misapplied.
func TestNonDeterminismIsDetected(t *testing.T) {
	e := newEnv(t)
	ctr := newCounters()

	v1 := tempo.NewRegistry()
	tempo.Register(v1, "wf", func(c *tempo.Context, _ struct{}) (int, error) {
		step := func(name string) (int, error) {
			return tempo.Step(c, name, func(context.Context, tempo.StepInfo) (int, error) { return ctr.hit(name), nil })
		}
		step("charge")
		step("ship")
		return 0, nil
	})
	runID := e.startRun("wf", struct{}{})
	// Crash on append #2, so only "charge" is recorded.
	if _, err := e.runner(v1, 2).Run(e.ctx, runID); !errors.Is(err, errSimulatedCrash) {
		t.Fatal(err)
	}

	// "v2" reordered the steps while the run was in flight.
	v2 := tempo.NewRegistry()
	tempo.Register(v2, "wf", func(c *tempo.Context, _ struct{}) (int, error) {
		step := func(name string) (int, error) {
			return tempo.Step(c, name, func(context.Context, tempo.StepInfo) (int, error) { return ctr.hit(name), nil })
		}
		step("ship")
		step("charge")
		return 0, nil
	})
	shipBefore, chargeBefore := ctr.get("ship"), ctr.get("charge") // v1 ran "ship" before its crash
	_, err := e.runner(v2, 0).Run(e.ctx, runID)
	var nde *tempo.NonDeterminismError
	if !errors.As(err, &nde) {
		t.Fatalf("got %v, want *NonDeterminismError", err)
	}
	t.Logf("error message: %v", nde)

	// The mismatching code must not have run any new side effects...
	if ctr.get("ship") != shipBefore || ctr.get("charge") != chargeBefore {
		t.Fatal("mismatched code executed a step")
	}
	// ...and the run stays open so the code can be fixed and redeployed.
	if run, _ := e.store.GetRun(e.ctx, runID); run.Status != store.StatusRunning {
		t.Fatalf("run status = %s, want running", run.Status)
	}
}

// New code that does LESS than history recorded is also a mismatch.
func TestNonDeterminismWhenCodeSkipsRecordedSteps(t *testing.T) {
	e := newEnv(t)
	ctr := newCounters()
	runID := e.startRun("three-steps", struct{}{})
	if _, err := e.runner(threeSteps(ctr), 4).Run(e.ctx, runID); !errors.Is(err, errSimulatedCrash) {
		t.Fatal(err) // crash on the final RunCompleted append: all three steps recorded
	}

	shorter := tempo.NewRegistry()
	tempo.Register(shorter, "three-steps", func(c *tempo.Context, _ struct{}) (int, error) {
		tempo.Step(c, "a", func(context.Context, tempo.StepInfo) (int, error) { return 0, nil })
		return 0, nil // forgot b and c
	})
	_, err := e.runner(shorter, 0).Run(e.ctx, runID)
	var nde *tempo.NonDeterminismError
	if !errors.As(err, &nde) {
		t.Fatalf("got %v, want *NonDeterminismError", err)
	}
}

// Live and replayed executions must hand the workflow identical values. Here a
// step returns a struct with an unexported field, which JSON drops. If Step
// returned the raw in-memory value on the live path, the workflow would see
// "secret" live but "" on replay.
func TestLiveAndReplayedStepValuesAreIdentical(t *testing.T) {
	type item struct {
		Name   string
		secret string
	}
	e := newEnv(t)
	var seen []string

	reg := tempo.NewRegistry()
	tempo.Register(reg, "wf", func(c *tempo.Context, _ struct{}) (int, error) {
		it, _ := tempo.Step(c, "make", func(context.Context, tempo.StepInfo) (item, error) {
			return item{Name: "x", secret: "hidden"}, nil
		})
		seen = append(seen, it.secret)
		tempo.Step(c, "other", func(context.Context, tempo.StepInfo) (int, error) { return 1, nil })
		return 0, nil
	})
	runID := e.startRun("wf", struct{}{})
	e.runner(reg, 2).Run(e.ctx, runID) // crash after "make" is recorded
	if _, err := e.runner(reg, 0).Run(e.ctx, runID); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 2 || seen[0] != seen[1] {
		t.Fatalf("workflow saw %q live vs replayed; must be identical", seen)
	}
}

// ---------------------------------------------------------------------------
// Idempotency keys
// ---------------------------------------------------------------------------

func TestIdempotencyKeys(t *testing.T) {
	e := newEnv(t)
	var mu sync.Mutex
	var keys []string

	reg := tempo.NewRegistry()
	tempo.Register(reg, "loop", func(c *tempo.Context, _ struct{}) (int, error) {
		for i := 0; i < 3; i++ {
			// Same step NAME every iteration: keys must still differ.
			tempo.Step(c, "charge", func(_ context.Context, info tempo.StepInfo) (int, error) {
				mu.Lock()
				keys = append(keys, info.IdempotencyKey)
				mu.Unlock()
				return 0, nil
			})
		}
		return 0, nil
	})
	runID := e.startRun("loop", struct{}{})
	e.runner(reg, 3).Run(e.ctx, runID) // crash recording the 3rd charge
	e.runner(reg, 0).Run(e.ctx, runID) // resume: 3rd charge executes again

	// keys = [k1, k2, k3(first attempt), k3(after resume)]
	if len(keys) != 4 {
		t.Fatalf("got %d step executions, want 4: %v", len(keys), keys)
	}
	if keys[0] == keys[1] || keys[1] == keys[2] {
		t.Fatalf("keys for repeated step name collided: %v", keys)
	}
	if keys[2] != keys[3] {
		t.Fatalf("re-executed step got a different key (%q vs %q); downstream dedupe would fail", keys[2], keys[3])
	}
}

// ---------------------------------------------------------------------------
// Concurrency
// ---------------------------------------------------------------------------

// Two workers racing on the same run (nothing prevents it in milestone 1;
// leases arrive in milestone 2) must not corrupt the history. Optimistic
// concurrency makes the loser fail with ErrConflict instead.
func TestConcurrentRunnersCannotCorruptHistory(t *testing.T) {
	e := newEnv(t)

	reg := tempo.NewRegistry()
	tempo.Register(reg, "slow", func(c *tempo.Context, _ struct{}) (int, error) {
		for _, name := range []string{"a", "b", "c", "d"} {
			if _, err := tempo.Step(c, name, func(context.Context, tempo.StepInfo) (int, error) {
				time.Sleep(15 * time.Millisecond) // widen the race window
				return 1, nil
			}); err != nil {
				return 0, err
			}
		}
		return 0, nil
	})
	runID := e.startRun("slow", struct{}{})

	var wg sync.WaitGroup
	errs := make([]error, 2)
	start := make(chan struct{})
	for i := range errs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			_, errs[i] = e.runner(reg, 0).Run(e.ctx, runID)
		}(i)
	}
	close(start)
	wg.Wait()

	successes := 0
	for _, err := range errs {
		switch {
		case err == nil:
			successes++
		case errors.Is(err, store.ErrConflict), errors.Is(err, store.ErrRunClosed):
			// the loser, as expected
		default:
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if successes < 1 {
		t.Fatalf("no runner finished the run: %v", errs)
	}

	// Whatever happened, the log must be gapless with exactly one completion
	// per step and exactly one RunCompleted. (eventTypes also checks seqs.)
	want := []store.EventType{
		store.EventRunStarted,
		store.EventStepCompleted, store.EventStepCompleted, store.EventStepCompleted, store.EventStepCompleted,
		store.EventRunCompleted,
	}
	if got := e.eventTypes(runID); !reflect.DeepEqual(got, want) {
		t.Fatalf("history = %v, want %v", got, want)
	}
}
