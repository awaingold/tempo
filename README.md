# Tempo

A small, self-hostable **durable workflow engine** in Go + Postgres.
Write multi-step workflows as ordinary Go functions; Tempo guarantees they survive
crashes, retries and restarts by recording every step in an append-only event log
and *replaying* the function to resume.

> **Status: Milestone 1 of 5.** Event log, store layer, and the in-process replay
> runner. Distributed workers, timers, signals, dashboard and benchmarks are next.

## Quickstart

```bash
go mod tidy              # first time only: generates go.sum
make race                # starts Postgres via docker compose, runs all tests
```

Tests need `TEMPO_TEST_DATABASE_URL` (the Makefile sets a default that matches
`docker-compose.yml`).

## What a workflow looks like

```go
func OrderWorkflow(c *tempo.Context, order Order) (Receipt, error) {
    charge, err := tempo.Step(c, "charge-card", func(ctx context.Context, info tempo.StepInfo) (Charge, error) {
        // info.IdempotencyKey is stable across crashes: pass it to Stripe.
        return stripe.Charge(ctx, order.CardToken, order.Total, info.IdempotencyKey)
    })
    if err != nil {
        return Receipt{}, err
    }
    // ... more steps
}
```

## Design notes (running log; becomes the design doc)

**Event sourcing.** `events` is the source of truth: one append-only row per fact,
keyed `(run_id, seq)`. `runs` is a denormalized projection for listing/filtering.
Immutability is enforced by a database trigger, not by convention.

**Replay.** A workflow function can't be paused and serialized, so to resume we
re-execute it from the top. Each `Step` call consults the history: a recorded
outcome is returned without running the step; the first unrecorded step runs for
real and is appended before the function continues.

**Optimistic concurrency.** `AppendEvents(runID, expectedLastSeq, ...)` is a
compare-and-swap on `runs.last_seq`. A stale writer gets `ErrConflict` and writes
nothing; gaps and duplicate seqs are impossible. (Milestone 2 adds lease-token
*fencing* in the same transaction.)

**Delivery semantics.** A step's completion is recorded once and a run finishes
once, but a step's *side effect* is **at-least-once**: a crash between the side
effect and its record causes a re-run on resume. Steps receive an idempotency key
(`runID/ordinal-name/attempt`), stable across re-runs, so downstream systems can
deduplicate. The key includes the step's ordinal so repeated step names (in a
loop) don't collide.

**Determinism.** Workflow code must make the same Step calls in the same order on
every execution. Mismatches against history raise `NonDeterminismError` and leave
the run open (so a bad deploy can be fixed rather than permanently failing every
in-flight run). Live and replayed `Step` calls return JSON-round-tripped values so
code can't behave differently the second time.

**Tradeoffs worth knowing**
- `jsonb` payloads are queryable but normalized (whitespace, key order) and reject
  `\u0000`; `json` would preserve bytes exactly.
- `Step` is a function, not a method, because Go methods can't have type parameters.
- Postgres is the only dependency: simple guarantees, but throughput is bounded by
  one Postgres primary.

## Layout

```
internal/store/   Postgres access + embedded SQL migrations
internal/testdb/  test helper: migrated pool, skips locally / fails in CI if unset
sdk/              public API: Context, Step, Registry, Runner
```
