// Package store is the only code that talks to Postgres.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	// ErrRunNotFound: no run with that ID exists.
	ErrRunNotFound = errors.New("store: run not found")
	// ErrConflict: the caller's view of the log was stale. Someone else appended
	// first. The caller must stop; it must NOT retry the same append blindly.
	ErrConflict = errors.New("store: concurrent modification (stale expected seq)")
	// ErrRunClosed: the run already reached a terminal state; its log is frozen.
	ErrRunClosed = errors.New("store: run is closed")
	// ErrBadBatch: the batch itself is malformed (programming error).
	ErrBadBatch = errors.New("store: invalid event batch")
)

type RunStatus string

const (
	StatusRunning   RunStatus = "running"
	StatusCompleted RunStatus = "completed"
	StatusFailed    RunStatus = "failed"
	StatusCancelled RunStatus = "cancelled"
)

// Run is the summary row for a workflow run (a projection of its event log).
type Run struct {
	ID           string
	WorkflowType string
	Status       RunStatus
	Input        json.RawMessage
	Result       json.RawMessage
	Error        string
	LastSeq      int64
	CreatedAt    time.Time
	ClosedAt     *time.Time
}

type Store struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// CreateRun starts a run and writes its first event (RunStarted, seq 1) in a
// single transaction, so a run never exists without its history's first entry.
//
// It is idempotent on id: if the run already exists, nothing changes and
// created is false. That lets clients safely retry "start workflow" after a
// network timeout without launching a duplicate.
func (s *Store) CreateRun(ctx context.Context, id, workflowType string, input json.RawMessage) (created bool, err error) {
	if len(input) == 0 {
		input = json.RawMessage("null")
	}
	started := MustPayload(RunStartedPayload{WorkflowType: workflowType, Input: input})

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("store: begin: %w", err)
	}
	defer tx.Rollback(ctx) // no-op after a successful Commit

	tag, err := tx.Exec(ctx, `
		INSERT INTO runs (id, workflow_type, status, input, last_seq)
		VALUES ($1, $2, 'running', $3, 1)
		ON CONFLICT (id) DO NOTHING`,
		id, workflowType, input)
	if err != nil {
		return false, fmt.Errorf("store: insert run: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil // already exists
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO events (run_id, seq, type, payload) VALUES ($1, 1, $2, $3)`,
		id, string(EventRunStarted), started); err != nil {
		return false, fmt.Errorf("store: insert RunStarted: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("store: commit: %w", err)
	}
	return true, nil
}

// AppendEvents atomically appends events to a run's log and returns the new
// last seq.
//
// OPTIMISTIC CONCURRENCY: the caller passes expectedLastSeq, "the log ended at
// N when I last looked". The append succeeds only if that is still true.
// If another writer got in first, we return ErrConflict and write nothing.
//
// How it works: the UPDATE on the runs row is a compare-and-swap on last_seq.
// Postgres row-locks the row, so two concurrent appenders are serialized; the
// second one re-evaluates its WHERE clause after the first commits, sees that
// last_seq has moved, and matches zero rows. This also makes gaps impossible:
// a writer can't skip ahead, because expectedLastSeq must equal the true end.
//
// If the batch ends with a terminal event (RunCompleted / RunFailed), the run
// summary row is closed in the same transaction. A terminal event must be the
// last in its batch.
func (s *Store) AppendEvents(ctx context.Context, runID string, expectedLastSeq int64, events []NewEvent) (int64, error) {
	if len(events) == 0 {
		return expectedLastSeq, nil
	}
	for i, e := range events {
		if e.Type.IsTerminal() && i != len(events)-1 {
			return 0, fmt.Errorf("%w: %s must be the last event in a batch", ErrBadBatch, e.Type)
		}
	}
	newLast := expectedLastSeq + int64(len(events))

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("store: begin: %w", err)
	}
	defer tx.Rollback(ctx)

	// The compare-and-swap. Also refuses to touch closed runs.
	tag, err := tx.Exec(ctx, `
		UPDATE runs SET last_seq = $3
		WHERE id = $1 AND last_seq = $2 AND status = 'running'`,
		runID, expectedLastSeq, newLast)
	if err != nil {
		return 0, fmt.Errorf("store: advance last_seq: %w", err)
	}
	if tag.RowsAffected() == 0 {
		// Zero rows tells us *that* it failed; a second query tells us *why*,
		// so callers can react differently to "closed" vs "stale".
		var status string
		err := tx.QueryRow(ctx, `SELECT status FROM runs WHERE id = $1`, runID).Scan(&status)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return 0, ErrRunNotFound
		case err != nil:
			return 0, fmt.Errorf("store: classify append failure: %w", err)
		case RunStatus(status) != StatusRunning:
			return 0, ErrRunClosed
		default:
			return 0, ErrConflict
		}
	}

	// Insert the events with consecutive seqs, pipelined in one round trip.
	batch := &pgx.Batch{}
	for i, e := range events {
		payload := e.Payload
		if len(payload) == 0 {
			payload = json.RawMessage("{}")
		}
		batch.Queue(`INSERT INTO events (run_id, seq, type, payload) VALUES ($1, $2, $3, $4)`,
			runID, expectedLastSeq+1+int64(i), string(e.Type), payload)
	}
	br := tx.SendBatch(ctx, batch)
	for range events {
		if _, err := br.Exec(); err != nil {
			_ = br.Close()
			return 0, fmt.Errorf("store: insert event: %w", err)
		}
	}
	if err := br.Close(); err != nil {
		return 0, fmt.Errorf("store: insert events: %w", err)
	}

	// Close the run summary if this batch ended it.
	last := events[len(events)-1]
	switch last.Type {
	case EventRunCompleted:
		var p RunCompletedPayload
		if err := json.Unmarshal(last.Payload, &p); err != nil {
			return 0, fmt.Errorf("%w: bad RunCompleted payload: %v", ErrBadBatch, err)
		}
		if len(p.Result) == 0 {
			p.Result = json.RawMessage("null")
		}
		if _, err := tx.Exec(ctx, `
			UPDATE runs SET status = 'completed', result = $2, closed_at = now() WHERE id = $1`,
			runID, p.Result); err != nil {
			return 0, fmt.Errorf("store: close run: %w", err)
		}
	case EventRunFailed:
		var p RunFailedPayload
		if err := json.Unmarshal(last.Payload, &p); err != nil {
			return 0, fmt.Errorf("%w: bad RunFailed payload: %v", ErrBadBatch, err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE runs SET status = 'failed', error = $2, closed_at = now() WHERE id = $1`,
			runID, p.Error); err != nil {
			return 0, fmt.Errorf("store: close run: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("store: commit: %w", err)
	}
	return newLast, nil
}

// LoadEvents returns a run's full history in seq order.
// An unknown run yields ErrRunNotFound (every run has at least RunStarted).
func (s *Store) LoadEvents(ctx context.Context, runID string) ([]Event, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT seq, type, payload, created_at FROM events WHERE run_id = $1 ORDER BY seq`, runID)
	if err != nil {
		return nil, fmt.Errorf("store: load events: %w", err)
	}
	defer rows.Close()

	var out []Event
	for rows.Next() {
		var (
			e       Event
			typ     string
			payload []byte
		)
		if err := rows.Scan(&e.Seq, &typ, &payload, &e.CreatedAt); err != nil {
			return nil, fmt.Errorf("store: scan event: %w", err)
		}
		e.RunID, e.Type, e.Payload = runID, EventType(typ), json.RawMessage(payload)
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: load events: %w", err)
	}
	if len(out) == 0 {
		return nil, ErrRunNotFound
	}
	return out, nil
}

// GetRun returns the run's summary row.
func (s *Store) GetRun(ctx context.Context, id string) (Run, error) {
	var (
		r          Run
		status     string
		input, res []byte
		errText    *string
	)
	err := s.pool.QueryRow(ctx, `
		SELECT id, workflow_type, status, input, result, error, last_seq, created_at, closed_at
		FROM runs WHERE id = $1`, id).
		Scan(&r.ID, &r.WorkflowType, &status, &input, &res, &errText, &r.LastSeq, &r.CreatedAt, &r.ClosedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Run{}, ErrRunNotFound
	}
	if err != nil {
		return Run{}, fmt.Errorf("store: get run: %w", err)
	}
	r.Status = RunStatus(status)
	r.Input, r.Result = json.RawMessage(input), json.RawMessage(res)
	if errText != nil {
		r.Error = *errText
	}
	return r, nil
}
