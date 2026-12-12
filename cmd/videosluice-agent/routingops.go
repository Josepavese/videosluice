package main

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/Josepavese/videosluice/agentwire"
	"github.com/Josepavese/videosluice/routing"
)

// routingPreview, routingApply, routingRollback and routingProgress bind the
// routing control transaction protocol to the agentic surface. Every mutation
// is the store's own compare-and-swap transaction: the surface never carries
// an invented revision, selection or operation ID past the protocol.
func routingPreview(params map[string]string) (agentwire.Envelope, error) {
	return routingMutate("routing.preview", routing.ControlActionPreview, params)
}

func routingApply(params map[string]string) (agentwire.Envelope, error) {
	return routingMutate("routing.apply", routing.ControlActionApply, params)
}

func routingRollback(params map[string]string) (agentwire.Envelope, error) {
	return routingMutate("routing.rollback", routing.ControlActionRollback, params)
}

func routingProgress(params map[string]string) (agentwire.Envelope, error) {
	return routingMutate("routing.progress", routing.ControlActionProgress, params)
}

func routingMutate(name string, action string, params map[string]string) (agentwire.Envelope, error) {
	socket, err := absoluteSocketPath(params["routing-control-socket"])
	if err != nil {
		return agentwire.Envelope{}, err
	}
	request := routing.ControlRequest{
		Schema: routing.ControlSchema, RequestID: "videosluice-agent-" + action, Action: action,
	}
	switch action {
	case routing.ControlActionPreview, routing.ControlActionApply:
		revision, parseErr := parseRevision(params["expected-revision"])
		if parseErr != nil {
			return agentwire.Fail(name, map[string]string{"action": action}, parseErr)
		}
		selections, parseErr := parsePairs(params["selection"])
		if parseErr != nil {
			return agentwire.Fail(name, map[string]string{"action": action}, parseErr)
		}
		sources, parseErr := parsePairs(params["source-selection"])
		if parseErr != nil {
			return agentwire.Fail(name, map[string]string{"action": action}, parseErr)
		}
		if action == routing.ControlActionApply && len(selections) == 0 {
			return agentwire.Fail(name, map[string]string{"action": action},
				&agentwire.CommandError{Code: "invalid_parameter", Message: "apply requires at least one selection"})
		}
		request.ExpectedRevision = revision
		request.Selections = selections
		request.SourceSelections = sources
	case routing.ControlActionRollback:
		revision, parseErr := parseRevision(params["expected-revision"])
		if parseErr != nil {
			return agentwire.Fail(name, map[string]string{"action": action}, parseErr)
		}
		request.ExpectedRevision = revision
	case routing.ControlActionProgress:
		request.OperationID = strings.TrimSpace(params["operation-id"])
		if request.OperationID == "" {
			return agentwire.Fail(name, map[string]string{"action": action},
				&agentwire.CommandError{Code: "invalid_parameter", Message: "progress requires an operation-id"})
		}
	}
	response, err := routingExchange(socket, request)
	if err != nil {
		return agentwire.Fail(name, map[string]string{"routing_control_socket": socket},
			&agentwire.CommandError{Code: "routing_unavailable", Message: err.Error()})
	}
	if !response.OK {
		message := "routing " + action + " refused"
		detail := ""
		code := "routing_refused"
		if response.Error != nil {
			message = response.Error.Message
			detail = fmt.Sprintf("code=%s phase=%s", response.Error.Code, response.Error.Phase)
		}
		return agentwire.Fail(name, map[string]string{"routing_control_socket": socket},
			&agentwire.CommandError{Code: code, Message: message, Detail: detail})
	}
	var summary any
	if action == routing.ControlActionPreview && response.Preview != nil {
		summary = previewSummaryOf(response.Preview)
	} else {
		summary = operationSummaryOf(action, response)
	}
	envelope, err := agentwire.NewEnvelope(name, summary)
	if err != nil {
		return agentwire.Envelope{}, err
	}
	if response.Preview != nil {
		envelope, err = envelope.WithDetail(map[string]any{"preview": response.Preview, "operation": response.Operation})
	} else {
		envelope, err = envelope.WithDetail(map[string]any{"operation": response.Operation})
	}
	if err != nil {
		return agentwire.Envelope{}, err
	}
	aggregates := []string{}
	if response.Catalog != nil {
		aggregates = append(aggregates, "catalog")
	}
	if len(response.Runtime) > 0 {
		aggregates = append(aggregates, "runtime")
	}
	if len(aggregates) > 0 {
		return envelope.WithOmission(agentwire.Omitted{
			Reason: "complete " + strings.Join(aggregates, " and ") + " records (summary carries digests only)",
			Total:  len(aggregates), Shown: 0, Targets: aggregates,
			Continue: fmt.Sprintf("%s routing read --routing-control-socket %s", invocation, socket),
		})
	}
	return envelope, nil
}

type previewSummary struct {
	Action                string   `json:"action"`
	CurrentRevision       uint64   `json:"current_revision"`
	CandidateRevision     uint64   `json:"candidate_revision"`
	ApplyExpectedRevision uint64   `json:"apply_expected_revision"`
	ChangedSourceIDs      []string `json:"changed_source_ids"`
	ChangedStreamIDs      []string `json:"changed_stream_ids"`
}

func previewSummaryOf(preview *routing.Preview) previewSummary {
	return previewSummary{
		Action: "preview", CurrentRevision: preview.CurrentRevision,
		CandidateRevision: preview.Candidate.Revision,
		// The preview contract: a later apply presents the candidate's
		// predecessor as its expected revision; preview reserves nothing.
		ApplyExpectedRevision: preview.Candidate.Revision - 1,
		ChangedSourceIDs:      preview.ChangedSourceIDs,
		ChangedStreamIDs:      preview.ChangedStreamIDs,
	}
}

type operationSummary struct {
	Action    string         `json:"action"`
	Operation map[string]any `json:"operation"`
	Plan      map[string]any `json:"plan,omitempty"`
}

func operationSummaryOf(action string, response routing.ControlResponse) operationSummary {
	summary := operationSummary{Action: action, Operation: map[string]any{}}
	if operation := response.Operation; operation != nil {
		summary.Operation = map[string]any{
			"operation_id": operation.OperationID, "action": operation.Action, "state": operation.State,
			"phase": operation.Phase, "expected_revision": operation.ExpectedRevision,
			"started_at": operation.StartedAt, "finished_at": operation.FinishedAt,
		}
		if operation.Error != nil {
			summary.Operation["error"] = map[string]any{"code": operation.Error.Code, "message": operation.Error.Message}
		}
	}
	if plan := response.Plan; plan != nil {
		summary.Plan = map[string]any{"revision": plan.Revision, "selections": plan.Selections}
	}
	return summary
}

func parseRevision(raw string) (uint64, *agentwire.CommandError) {
	revision, err := strconv.ParseUint(strings.TrimSpace(raw), 10, 64)
	if err != nil || revision == 0 {
		return 0, &agentwire.CommandError{Code: "invalid_parameter",
			Message: fmt.Sprintf("expected-revision %q is not a positive plan revision", raw)}
	}
	return revision, nil
}

// parsePairs turns repeated key=value parameters (comma-joined by the CLI
// parameter parser) into the request's selection map.
func parsePairs(raw string) (map[string]string, *agentwire.CommandError) {
	pairs := map[string]string{}
	for _, pair := range strings.Split(raw, ",") {
		if strings.TrimSpace(pair) == "" {
			continue
		}
		key, value, found := strings.Cut(pair, "=")
		key, value = strings.TrimSpace(key), strings.TrimSpace(value)
		if !found || key == "" || value == "" {
			return nil, &agentwire.CommandError{Code: "invalid_parameter",
				Message: fmt.Sprintf("selection %q is not in key=value form", pair)}
		}
		pairs[key] = value
	}
	return pairs, nil
}
