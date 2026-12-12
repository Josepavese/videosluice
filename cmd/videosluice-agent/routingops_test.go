package main

import (
	"bytes"
	"encoding/json"
	"net"
	"strings"
	"testing"

	"github.com/Josepavese/videosluice/routing"
)

func TestRoutingPreviewPreparesTheExactFollowUpApply(t *testing.T) {
	socket := serveOnce(t, func(connection net.Conn) {
		request := readControlRequest(t, connection)
		if request.Action != routing.ControlActionPreview || request.ExpectedRevision != 3 ||
			request.Selections["live"] != "live-balanced" || request.SourceSelections["front"] != "front-1080p30" ||
			request.OperationID != "" {
			t.Errorf("preview request violates the protocol: %+v", request)
		}
		_ = json.NewEncoder(connection).Encode(routing.ControlResponse{
			Schema: routing.ControlSchema, RequestID: request.RequestID, OK: true,
			Preview: &routing.Preview{
				CurrentRevision: 3, Candidate: routing.Plan{Revision: 4},
				ChangedSourceIDs: []string{"front"}, ChangedStreamIDs: []string{"live"},
			},
		})
	})
	var out, errOut bytes.Buffer
	if code := run([]string{"routing", "preview", "--routing-control-socket", socket,
		"--expected-revision", "3", "--selection", "live=live-balanced",
		"--source-selection", "front=front-1080p30"}, &out, &errOut); code != 0 {
		t.Fatalf("preview failed: %s", errOut.String())
	}
	envelope := decodeEnvelope(t, out.Bytes())
	var summary map[string]any
	if err := json.Unmarshal(envelope.Summary, &summary); err != nil {
		t.Fatal(err)
	}
	if summary["apply_expected_revision"].(float64) != 3 || summary["candidate_revision"].(float64) != 4 {
		t.Fatalf("preview summary is wrong: %v", summary)
	}
	if !strings.Contains(string(envelope.Detail), `"changed_stream_ids":["live"]`) {
		t.Fatalf("preview detail is not complete: %s", envelope.Detail)
	}
}

func TestRoutingApplyTransactsUnderCAS(t *testing.T) {
	socket := serveOnce(t, func(connection net.Conn) {
		request := readControlRequest(t, connection)
		if request.Action != routing.ControlActionApply || request.ExpectedRevision != 3 ||
			request.Selections["live"] != "live-balanced" || request.OperationID != "" {
			t.Errorf("apply request violates the protocol: %+v", request)
		}
		_ = json.NewEncoder(connection).Encode(routing.ControlResponse{
			Schema: routing.ControlSchema, RequestID: request.RequestID, OK: true,
			Catalog: &routing.ControlCatalog{Revision: "rev-7", Sources: []string{"front"}},
			Plan: &routing.Plan{Revision: 4, CatalogRevision: "rev-7",
				Selections: map[string]string{"live": "live-balanced"}},
			Operation: &routing.ControlOperation{
				OperationID: "20261212T170000Z-7f3a", Action: "apply", State: "completed", Phase: "settled",
				ExpectedRevision: 3, StartedAt: "2026-12-12T17:00:00Z", FinishedAt: "2026-12-12T17:00:01Z",
			},
			Runtime: map[string]routing.ControlStreamRuntime{"live": {SourceRef: "front", Generation: 9}},
		})
	})
	var out, errOut bytes.Buffer
	if code := run([]string{"routing", "apply", "--routing-control-socket", socket,
		"--expected-revision", "3", "--selection", "live=live-balanced"}, &out, &errOut); code != 0 {
		t.Fatalf("apply failed: %s", errOut.String())
	}
	envelope := decodeEnvelope(t, out.Bytes())
	var summary map[string]any
	if err := json.Unmarshal(envelope.Summary, &summary); err != nil {
		t.Fatal(err)
	}
	operation := summary["operation"].(map[string]any)
	if operation["state"] != "completed" || operation["operation_id"] != "20261212T170000Z-7f3a" {
		t.Fatalf("operation summary is wrong: %v", operation)
	}
	if summary["plan"].(map[string]any)["revision"].(float64) != 4 {
		t.Fatalf("plan summary is wrong: %v", summary)
	}
	if envelope.Omitted == nil || envelope.Omitted.Total != 2 ||
		!strings.Contains(envelope.Omitted.Continue, "routing read") {
		t.Fatalf("response aggregates are not declared: %+v", envelope.Omitted)
	}
}

func TestRoutingRefusalsAreMachineReadable(t *testing.T) {
	socket := serveOnce(t, func(connection net.Conn) {
		request := readControlRequest(t, connection)
		_ = json.NewEncoder(connection).Encode(routing.ControlResponse{
			Schema: routing.ControlSchema, RequestID: request.RequestID, OK: false,
			Error: &routing.ControlError{Code: "revision_conflict", Message: "plan revision moved", Phase: "admission"},
		})
	})
	var out, errOut bytes.Buffer
	if code := run([]string{"routing", "apply", "--routing-control-socket", socket,
		"--expected-revision", "3", "--selection", "live=live-balanced"}, &out, &errOut); code != 1 {
		t.Fatalf("revision conflict was not an error: %d", code)
	}
	failed := decodeEnvelope(t, out.Bytes())
	if failed.OK || failed.Error == nil || failed.Error.Message != "plan revision moved" ||
		!strings.Contains(failed.Error.Detail, "revision_conflict") {
		t.Fatalf("conflict is not machine readable: %+v", failed.Error)
	}

	out.Reset()
	if code := run([]string{"routing", "apply", "--routing-control-socket", socket,
		"--selection", "live=live-balanced"}, &out, &errOut); code != 2 {
		t.Fatalf("apply without expected-revision was accepted: %d", code)
	}
	out.Reset()
	if code := run([]string{"routing", "apply", "--routing-control-socket", socket,
		"--expected-revision", "3", "--selection", "broken"}, &out, &errOut); code != 1 {
		t.Fatalf("malformed selection was not refused: %d", code)
	}
	if failed := decodeEnvelope(t, out.Bytes()); failed.Error == nil || failed.Error.Code != "invalid_parameter" {
		t.Fatalf("selection refusal is not machine readable: %+v", failed.Error)
	}
	out.Reset()
	if code := run([]string{"routing", "apply", "--routing-control-socket", socket,
		"--expected-revision", "3"}, &out, &errOut); code != 2 {
		t.Fatalf("apply without the required selection was accepted: %d", code)
	}
}

func TestRoutingRollbackAndProgressUseTheSameProtocol(t *testing.T) {
	socket := serveOnce(t, func(connection net.Conn) {
		request := readControlRequest(t, connection)
		switch request.Action {
		case routing.ControlActionRollback:
			if request.ExpectedRevision != 4 || request.Selections != nil || request.OperationID != "" {
				t.Errorf("rollback request violates the protocol: %+v", request)
			}
			_ = json.NewEncoder(connection).Encode(routing.ControlResponse{
				Schema: routing.ControlSchema, RequestID: request.RequestID, OK: true,
				Plan: &routing.Plan{Revision: 5, Selections: map[string]string{"live": "live-sd"}},
				Operation: &routing.ControlOperation{
					OperationID: "20261212T170100Z-9c11", Action: "rollback", State: "completed", Phase: "settled",
					ExpectedRevision: 4, StartedAt: "2026-12-12T17:01:00Z", FinishedAt: "2026-12-12T17:01:01Z",
				},
			})
		case routing.ControlActionProgress:
			if request.ExpectedRevision != 0 || request.Selections != nil || request.OperationID != "20261212T170100Z-9c11" {
				t.Errorf("progress request violates the protocol: %+v", request)
			}
			_ = json.NewEncoder(connection).Encode(routing.ControlResponse{
				Schema: routing.ControlSchema, RequestID: request.RequestID, OK: true,
				Operation: &routing.ControlOperation{
					OperationID: "20261212T170100Z-9c11", Action: "rollback", State: "failed", Phase: "settled",
					ExpectedRevision: 4, StartedAt: "2026-12-12T17:01:00Z", FinishedAt: "2026-12-12T17:01:02Z",
					Error: &routing.ControlError{Code: "source_unavailable", Message: "capture owner did not answer"},
				},
			})
		default:
			t.Errorf("unexpected action %q", request.Action)
		}
	})
	var out, errOut bytes.Buffer
	if code := run([]string{"routing", "rollback", "--routing-control-socket", socket,
		"--expected-revision", "4"}, &out, &errOut); code != 0 {
		t.Fatalf("rollback failed: %s", errOut.String())
	}
	envelope := decodeEnvelope(t, out.Bytes())
	var summary map[string]any
	if err := json.Unmarshal(envelope.Summary, &summary); err != nil {
		t.Fatal(err)
	}
	if summary["operation"].(map[string]any)["state"] != "completed" ||
		summary["plan"].(map[string]any)["revision"].(float64) != 5 {
		t.Fatalf("rollback summary is wrong: %v", summary)
	}

	out.Reset()
	if code := run([]string{"routing", "progress", "--routing-control-socket", socket,
		"--operation-id", "20261212T170100Z-9c11"}, &out, &errOut); code != 0 {
		t.Fatalf("progress failed: %s", errOut.String())
	}
	progress := decodeEnvelope(t, out.Bytes())
	payload := string(progress.Summary)
	if !strings.Contains(payload, `"state":"failed"`) || !strings.Contains(payload, "source_unavailable") {
		t.Fatalf("progress summary misses the failure: %s", payload)
	}
	if !strings.Contains(string(progress.Detail), "capture owner did not answer") {
		t.Fatalf("progress detail is not complete: %s", progress.Detail)
	}
}

func TestMCPMutationArgumentsCarryRepeatableSelections(t *testing.T) {
	socket := serveOnce(t, func(connection net.Conn) {
		request := readControlRequest(t, connection)
		if request.Selections["live"] != "live-balanced" || request.Selections["archive"] != "archive-sd" {
			t.Errorf("repeatable selections were lost: %+v", request.Selections)
		}
		_ = json.NewEncoder(connection).Encode(routing.ControlResponse{
			Schema: routing.ControlSchema, RequestID: request.RequestID, OK: true,
			Operation: &routing.ControlOperation{OperationID: "op-1", Action: "apply", State: "completed"},
		})
	})
	var out bytes.Buffer
	request := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"routing.apply","arguments":{` +
		`"routing-control-socket":"` + socket + `","expected-revision":"3","selection":["live=live-balanced","archive=archive-sd"]}}}`
	if code := serveMCP(strings.NewReader(request+"\n"), &out); code != 0 {
		t.Fatalf("server exited with %d", code)
	}
	response := decodeRPC(t, strings.TrimSpace(out.String()))
	result, _ := response["result"].(map[string]any)
	if isError, _ := result["isError"].(bool); isError {
		t.Fatalf("MCP mutation failed: %v", response)
	}
	contents, _ := result["content"].([]any)
	if len(contents) != 1 {
		t.Fatalf("unexpected tool content: %v", result)
	}
	envelope := decodeEnvelope(t, []byte(contents[0].(map[string]any)["text"].(string)))
	var summary map[string]any
	if err := json.Unmarshal(envelope.Summary, &summary); err != nil {
		t.Fatal(err)
	}
	if summary["operation"].(map[string]any)["state"] != "completed" {
		t.Fatalf("MCP mutation did not return the envelope: %v", summary)
	}
}

func readControlRequest(t *testing.T, connection net.Conn) routing.ControlRequest {
	t.Helper()
	request := routing.ControlRequest{}
	if err := json.NewDecoder(connection).Decode(&request); err != nil {
		t.Fatal(err)
	}
	if request.Schema != routing.ControlSchema {
		t.Fatalf("wrong control schema %q", request.Schema)
	}
	return request
}
