package store

import (
	"encoding/json"
	"time"
)

// EventType names the kind of fact an event records.
//
// Milestone 1 only needs the five below. Later milestones add TimerStarted,
// TimerFired, SignalReceived, CancelRequested and RunCancelled.
type EventType string

const (
	EventRunStarted    EventType = "RunStarted"
	EventStepCompleted EventType = "StepCompleted"
	EventStepFailed    EventType = "StepFailed"
	EventRunCompleted  EventType = "RunCompleted"
	EventRunFailed     EventType = "RunFailed"
)

// IsTerminal reports whether an event closes the run. Nothing may follow one.
func (t EventType) IsTerminal() bool {
	return t == EventRunCompleted || t == EventRunFailed
}

// Event is a stored fact. Seq is assigned by the store: 1, 2, 3, ... per run.
type Event struct {
	RunID     string
	Seq       int64
	Type      EventType
	Payload   json.RawMessage
	CreatedAt time.Time
}

// NewEvent is an event that hasn't been written yet. Callers never choose a
// Seq; AppendEvents derives it from the expected position in the log, which is
// what lets the store detect concurrent writers.
type NewEvent struct {
	Type    EventType
	Payload json.RawMessage
}

// Payloads. Kept as typed structs so the shape of each event is explicit.

type RunStartedPayload struct {
	WorkflowType string          `json:"workflow_type"`
	Input        json.RawMessage `json:"input"`
}

type StepCompletedPayload struct {
	Name    string          `json:"name"`
	Ordinal int             `json:"ordinal"` // 1-based index of this step call within the run
	Attempt int             `json:"attempt"`
	Result  json.RawMessage `json:"result"`
}

type StepFailedPayload struct {
	Name    string `json:"name"`
	Ordinal int    `json:"ordinal"`
	Attempt int    `json:"attempt"`
	Error   string `json:"error"`
}

type RunCompletedPayload struct {
	Result json.RawMessage `json:"result"`
}

type RunFailedPayload struct {
	Error string `json:"error"`
}

// MustPayload marshals v or panics. Payload structs are plain data, so a
// failure here is a programming error, not a runtime condition.
func MustPayload(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		panic("store: cannot marshal event payload: " + err.Error())
	}
	return b
}
