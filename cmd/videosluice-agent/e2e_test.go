package main

import (
	"bytes"
	"encoding/json"
	"net"
	"strings"
	"testing"

	"github.com/Josepavese/videosluice/agentwire"
	"github.com/Josepavese/videosluice/routing"
)

// TestAgentGovernanceEndToEnd is the qualification proof of the agentic
// surface: an agent orients itself (skill, wiki, help) and then governs the
// system (status, preview, apply, progress) through the real product
// contracts on fixture sockets. Every response is checked against the
// context budget, and every drill-down is executed with the envelope's own
// continuation command, exactly as the skill teaches.
func TestAgentGovernanceEndToEnd(t *testing.T) {
	const summaryBudget = 4096
	statusSocket := serveOnce(t, func(connection net.Conn) {
		_ = json.NewEncoder(connection).Encode(fixtureStatus())
	})
	routingSocket := serveOnce(t, func(connection net.Conn) {
		request := readControlRequest(t, connection)
		switch request.Action {
		case routing.ControlActionRead:
			_ = json.NewEncoder(connection).Encode(routing.ControlResponse{
				Schema: routing.ControlSchema, RequestID: request.RequestID, OK: true,
				Catalog: &routing.ControlCatalog{Revision: "rev-7", Sources: []string{"front"},
					Streams: map[string]routing.ControlStreamCatalog{
						"live": {Type: "live", Options: map[string]routing.ControlStreamOption{
							"live-balanced": {SourceRef: "front", Width: 1280, Height: 720, FPS: 30}}}}},
				Plan: &routing.Plan{Revision: 3, CatalogRevision: "rev-7",
					Selections: map[string]string{"live": "live-sd"}},
				Runtime: map[string]routing.ControlStreamRuntime{
					"live": {SourceRef: "front", Generation: 1, Available: true, State: "running"},
				},
			})
		case routing.ControlActionPreview:
			_ = json.NewEncoder(connection).Encode(routing.ControlResponse{
				Schema: routing.ControlSchema, RequestID: request.RequestID, OK: true,
				Preview: &routing.Preview{CurrentRevision: 3, Candidate: routing.Plan{Revision: 4},
					ChangedStreamIDs: []string{"live"}},
			})
		case routing.ControlActionApply:
			if request.ExpectedRevision != 3 {
				t.Errorf("agent applied with a stale revision: %+v", request)
			}
			_ = json.NewEncoder(connection).Encode(routing.ControlResponse{
				Schema: routing.ControlSchema, RequestID: request.RequestID, OK: true,
				Plan: &routing.Plan{Revision: 4, Selections: map[string]string{"live": "live-balanced"}},
				Operation: &routing.ControlOperation{
					OperationID: "e2e-operation-1", Action: "apply", State: "completed", Phase: "settled",
					ExpectedRevision: 3, StartedAt: "2026-12-12T17:30:00Z", FinishedAt: "2026-12-12T17:30:01Z",
				},
			})
		case routing.ControlActionProgress:
			if request.OperationID != "e2e-operation-1" {
				t.Errorf("agent asked progress for an invented operation: %+v", request)
			}
			_ = json.NewEncoder(connection).Encode(routing.ControlResponse{
				Schema: routing.ControlSchema, RequestID: request.RequestID, OK: true,
				Operation: &routing.ControlOperation{
					OperationID: "e2e-operation-1", Action: "apply", State: "completed", Phase: "settled",
					ExpectedRevision: 3, StartedAt: "2026-12-12T17:30:00Z", FinishedAt: "2026-12-12T17:30:01Z",
				},
			})
		default:
			t.Errorf("unexpected action %q", request.Action)
		}
	})

	// ORIENTATION: the skill teaches, the wiki maps, the help contracts.
	skillText := runOK(t, "skill")
	if !strings.Contains(skillText, "VideosSluice") && !strings.Contains(skillText, "VideoSluice") {
		t.Fatalf("skill does not teach the surface: %.60s", skillText)
	}
	wikiIndex := runOK(t, "wiki", "show")
	for _, expected := range []string{"routing", "status", "guard", "skill.show"} {
		if !strings.Contains(wikiIndex, expected) {
			t.Fatalf("wiki index misses %q", expected)
		}
	}
	wikiPage := runOK(t, "wiki", "show", "routing.apply")
	if !strings.Contains(wikiPage, "expected-revision") || !strings.Contains(wikiPage, "WIKI NAVIGATION") {
		t.Fatalf("capability wiki page is not the contract plus navigation: %.80s", wikiPage)
	}
	helpText := runOK(t, "help", "status", "get")
	if !strings.Contains(helpText, "SIDE EFFECTS") {
		t.Fatalf("help does not carry the contract: %.80s", helpText)
	}

	// GOVERNANCE: read state, follow the declared reduction, then transact.
	statusEnvelope := runEnvelope(t, summaryBudget, "status", "get", "--status-socket", statusSocket)
	if statusEnvelope.Omitted == nil || len(statusEnvelope.Omitted.Targets) == 0 {
		t.Fatalf("status response hides its reduction: %+v", statusEnvelope.Omitted)
	}
	// Execute the envelope's own continuation command, as the skill teaches.
	drilled := runContinuation(t, summaryBudget, statusEnvelope.Omitted.Continue)
	if drilled.Omitted != nil || !strings.Contains(string(drilled.Detail), "camera runtime attestation") {
		t.Fatalf("continuation did not reach the complete record: omitted=%+v", drilled.Omitted)
	}

	routingEnvelope := runEnvelope(t, summaryBudget, "routing", "read", "--routing-control-socket", routingSocket)
	var routingSummary map[string]any
	if err := json.Unmarshal(routingEnvelope.Summary, &routingSummary); err != nil {
		t.Fatal(err)
	}
	plan := routingSummary["plan"].(map[string]any)
	revision := plan["revision"].(float64)

	previewEnvelope := runEnvelope(t, summaryBudget, "routing", "preview",
		"--routing-control-socket", routingSocket, "--expected-revision", "3", "--selection", "live=live-balanced")
	var previewSummary map[string]any
	if err := json.Unmarshal(previewEnvelope.Summary, &previewSummary); err != nil {
		t.Fatal(err)
	}
	applyRevision := previewSummary["apply_expected_revision"].(float64)
	if applyRevision != revision {
		t.Fatalf("preview prepared revision %v but the plan holds %v", applyRevision, revision)
	}

	applyEnvelope := runEnvelope(t, summaryBudget, "routing", "apply",
		"--routing-control-socket", routingSocket, "--expected-revision", "3", "--selection", "live=live-balanced")
	var applySummary map[string]any
	if err := json.Unmarshal(applyEnvelope.Summary, &applySummary); err != nil {
		t.Fatal(err)
	}
	operationID := applySummary["operation"].(map[string]any)["operation_id"].(string)
	if operationID == "" {
		t.Fatal("apply returned no operation identity")
	}
	progressEnvelope := runEnvelope(t, summaryBudget, "routing", "progress",
		"--routing-control-socket", routingSocket, "--operation-id", operationID)
	if !strings.Contains(string(progressEnvelope.Summary), `"state":"completed"`) {
		t.Fatalf("progress did not reach the terminal snapshot: %s", progressEnvelope.Summary)
	}

	// MCP PARITY: the same governance travels the MCP projection.
	var mcpOut bytes.Buffer
	requests := []string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"wiki.show","arguments":{"page":"root"}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"status.get","arguments":{"status-socket":"` + statusSocket + `"}}}`,
	}
	if code := serveMCP(strings.NewReader(strings.Join(requests, "\n")+"\n"), &mcpOut); code != 0 {
		t.Fatalf("MCP server exited with %d", code)
	}
	lines := strings.Split(strings.TrimSpace(mcpOut.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("MCP session incomplete: %d responses", len(lines))
	}
	wikiResult := decodeRPC(t, lines[1])["result"].(map[string]any)
	if wikiResult["isError"].(bool) || !strings.Contains(mustJSON(t, wikiResult["content"]), "PAGES") {
		t.Fatalf("MCP wiki tool failed: %v", wikiResult)
	}
	statusResult := decodeRPC(t, lines[2])["result"].(map[string]any)
	if statusResult["isError"].(bool) {
		t.Fatalf("MCP status tool failed: %v", statusResult)
	}
}

// runOK runs a documentation command and returns its text output.
func runOK(t *testing.T, args ...string) string {
	t.Helper()
	var out, errOut bytes.Buffer
	if code := run(args, &out, &errOut); code != 0 {
		t.Fatalf("%v failed: code=%d err=%s", args, code, errOut.String())
	}
	return out.String()
}

// runEnvelope runs a capability command and proves its budget contract.
func runEnvelope(t *testing.T, summaryBudget int, args ...string) agentwire.Envelope {
	t.Helper()
	var out, errOut bytes.Buffer
	if code := run(args, &out, &errOut); code != 0 && code != 1 {
		t.Fatalf("%v failed: code=%d err=%s", args, code, errOut.String())
	}
	return checkBudget(t, out.Bytes(), summaryBudget)
}

// runContinuation executes an envelope's own continue command verbatim.
func runContinuation(t *testing.T, summaryBudget int, command string) agentwire.Envelope {
	t.Helper()
	fields := strings.Fields(command)
	if len(fields) < 2 || fields[0] != invocation {
		t.Fatalf("continuation is not an executable command: %q", command)
	}
	return runEnvelope(t, summaryBudget, fields[1:]...)
}

// checkBudget proves the context budget contract: bounded total response,
// bounded summary, and every reduction declared with counts that add up and
// an executable continuation command.
func checkBudget(t *testing.T, payload []byte, summaryBudget int) agentwire.Envelope {
	t.Helper()
	if len(payload) > 16384 {
		t.Fatalf("response risks flooding the agent context: %d bytes", len(payload))
	}
	envelope := decodeEnvelope(t, payload)
	if len(envelope.Summary) > summaryBudget {
		t.Fatalf("summary exceeds its budget: %d bytes", len(envelope.Summary))
	}
	if envelope.Omitted != nil {
		if envelope.Omitted.Total != envelope.Omitted.Shown+len(envelope.Omitted.Targets) {
			t.Fatalf("reduction counts do not add up: %+v", envelope.Omitted)
		}
		if envelope.Omitted.Continue == "" {
			t.Fatalf("reduction without a continuation command: %+v", envelope.Omitted)
		}
	}
	return envelope
}
