package agentwire

import (
	"encoding/json"
	"fmt"
)

// Omitted declares every part of the product state a response did not carry.
// A reduction that is not declared here is a protocol violation: the agent
// must always know the exact counts and the exact identifiers that retrieve
// the remainder. Continue is the exact command for Targets[0]; repeat it with
// each remaining identifier in Targets.
type Omitted struct {
	Reason   string   `json:"reason"`
	Total    int      `json:"total"`
	Shown    int      `json:"shown"`
	Targets  []string `json:"targets,omitempty"`
	Continue string   `json:"continue"`
}

// CommandError is the bounded, machine-readable failure of a capability.
type CommandError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Detail  string `json:"detail,omitempty"`
}

// Envelope is the output of every capability. Summary is always bounded and
// aggregated; Detail carries the complete data of exactly the requested
// scope, never a silent subset; Omitted declares every reduction.
type Envelope struct {
	Schema  string          `json:"schema"`
	Command string          `json:"command"`
	OK      bool            `json:"ok"`
	Summary json.RawMessage `json:"summary"`
	Detail  json.RawMessage `json:"detail,omitempty"`
	Omitted *Omitted        `json:"omitted,omitempty"`
	Error   *CommandError   `json:"error,omitempty"`
}

// NewEnvelope builds a successful envelope for one command.
func NewEnvelope(command string, summary any) (Envelope, error) {
	payload, err := json.Marshal(summary)
	if err != nil {
		return Envelope{}, fmt.Errorf("summary is not serializable: %w", err)
	}
	return Envelope{Schema: EnvelopeSchema, Command: command, OK: true, Summary: payload}, nil
}

// WithDetail attaches the complete data of the requested scope.
func (e Envelope) WithDetail(detail any) (Envelope, error) {
	payload, err := json.Marshal(detail)
	if err != nil {
		return Envelope{}, fmt.Errorf("detail is not serializable: %w", err)
	}
	e.Detail = payload
	return e, nil
}

// WithOmission declares a reduction. total is the complete count in the
// product state, shown what the envelope carries, targets the exact
// identifiers of the missing remainder, and continue the exact command that
// retrieves the first of them. Invalid declarations are refused so a response
// can never hide state behind a plausible-looking summary.
func (e Envelope) WithOmission(omitted Omitted) (Envelope, error) {
	if omitted.Total <= omitted.Shown || omitted.Shown < 0 {
		return Envelope{}, fmt.Errorf("omission %q does not describe a reduction: shown %d of %d",
			omitted.Reason, omitted.Shown, omitted.Total)
	}
	if omitted.Continue == "" {
		return Envelope{}, fmt.Errorf("omission %q names no continuation command", omitted.Reason)
	}
	if len(omitted.Targets) > 0 && len(omitted.Targets) != omitted.Total-omitted.Shown {
		return Envelope{}, fmt.Errorf("omission %q lists %d targets but %d items are missing",
			omitted.Reason, len(omitted.Targets), omitted.Total-omitted.Shown)
	}
	e.Omitted = &omitted
	return e, nil
}

// Fail builds a failed envelope whose summary still carries the bounded
// aggregate context of the failure.
func Fail(command string, summary any, failure *CommandError) (Envelope, error) {
	envelope, err := NewEnvelope(command, summary)
	if err != nil {
		return Envelope{}, err
	}
	envelope.OK = false
	envelope.Error = failure
	return envelope, nil
}
