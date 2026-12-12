package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"testing"

	"github.com/Josepavese/videosluice/agentwire"
)

func TestMCPToolsAreRegistryProjections(t *testing.T) {
	tools := agentwire.MCPToolsFor(agentwire.DefaultRegistry)
	if len(tools) == 0 {
		t.Fatal("no tools projected")
	}
	for _, tool := range tools {
		if tool.Name == "mcp.serve" {
			t.Fatal("the transport projected itself as a tool")
		}
		capability, ok := agentwire.DefaultRegistry.Get(tool.Name)
		if !ok {
			t.Fatalf("tool %s has no registry capability", tool.Name)
		}
		if !strings.Contains(tool.Description, capability.Contract) ||
			!strings.Contains(tool.Description, "help.show with target "+capability.Name) {
			t.Fatalf("tool %s description is not the registry contract", tool.Name)
		}
		properties, _ := tool.InputSchema["properties"].(map[string]any)
		for _, param := range capability.Params {
			schema, ok := properties[param.Name].(map[string]any)
			if !ok || schema["description"] != param.Contract {
				t.Fatalf("tool %s misses parameter %s", tool.Name, param.Name)
			}
			if param.Required {
				required, _ := tool.InputSchema["required"].([]string)
				found := false
				for _, name := range required {
					found = found || name == param.Name
				}
				if !found {
					t.Fatalf("tool %s does not require %s", tool.Name, param.Name)
				}
			}
		}
	}
}

func TestMCPToolPagesNeverFlood(t *testing.T) {
	tools := agentwire.MCPToolsFor(agentwire.DefaultRegistry)
	seen := []string{}
	cursor := ""
	pages := 0
	for {
		page := agentwire.MCPPage(tools, cursor)
		if len(page.Tools) > agentwire.MCPPageSize {
			t.Fatalf("page carries %d tools", len(page.Tools))
		}
		for _, tool := range page.Tools {
			seen = append(seen, tool.Name)
		}
		pages++
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
		if pages > 20 {
			t.Fatal("pagination does not terminate")
		}
	}
	if len(seen) != len(tools) {
		t.Fatalf("pagination lost tools: %d of %d", len(seen), len(tools))
	}
}

func TestMCPServerNegotiatesListsAndCalls(t *testing.T) {
	var out bytes.Buffer
	requests := []string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{"cursor":""}}`,
		`{"jsonrpc":"2.0","id":3,"method":"resources/read","params":{"uri":"videosluice://skill"}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"help.show","arguments":{"target":"status.get"}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"bogus.tool","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"bogus/method"}`,
	}
	if code := serveMCP(strings.NewReader(strings.Join(requests, "\n")+"\n"), &out); code != 0 {
		t.Fatalf("server exited with %d", code)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 6 {
		t.Fatalf("expected 6 responses (one notification, no reply), got %d:\n%s", len(lines), out.String())
	}
	initialize := decodeRPC(t, lines[0])
	result, _ := initialize["result"].(map[string]any)
	if result["protocolVersion"] != "2025-03-26" {
		t.Fatalf("protocol negotiation failed: %v", result)
	}
	list := decodeRPC(t, lines[1])
	tools, _ := list["result"].(map[string]any)["tools"].([]any)
	if len(tools) == 0 || len(tools) > agentwire.MCPPageSize {
		t.Fatalf("tools page is unbounded: %d", len(tools))
	}
	resource := decodeRPC(t, lines[2])
	text, _ := resource["result"].(map[string]any)["contents"].([]any)
	if len(text) != 1 || !strings.Contains(mustJSON(t, text[0]), "# VideoSluice") {
		t.Fatalf("skill resource is not served: %v", resource)
	}
	call := decodeRPC(t, lines[3])
	if isError, _ := call["result"].(map[string]any)["isError"].(bool); isError {
		t.Fatalf("help tool failed: %v", call)
	}
	if !strings.Contains(mustJSON(t, call["result"]), "videosluice.agentic.envelope.v1") {
		// help.show renders text, not an envelope: the contract text must be there.
		if !strings.Contains(mustJSON(t, call["result"]), "CONTRACT") {
			t.Fatalf("help tool returned no contract: %v", call)
		}
	}
	unknown := decodeRPC(t, lines[4])
	if unknown["error"] == nil {
		t.Fatalf("unknown tool was not refused: %v", unknown)
	}
	unknownMethod := decodeRPC(t, lines[5])
	if unknownMethod["error"] == nil {
		t.Fatalf("unknown method was not refused: %v", unknownMethod)
	}
}

func TestMCPToolPagesAcrossRequestsPartitionTheSurface(t *testing.T) {
	var out bytes.Buffer
	requests := []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"cursor":""}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{"cursor":""}}`,
	}
	if code := serveMCP(strings.NewReader(strings.Join(requests, "\n")+"\n"), &out); code != 0 {
		t.Fatalf("server exited with %d", code)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 responses, got %d", len(lines))
	}
	// Walk the whole paged surface across separate requests and require the
	// pages to partition it exactly: no gap, no duplicate, stable order.
	seen := map[string]bool{}
	cursor := ""
	requestID := 3
	for pages := 0; ; pages++ {
		if pages > 10 {
			t.Fatal("pagination does not terminate")
		}
		var response map[string]any
		if pages == 0 {
			response = decodeRPC(t, lines[0])
		} else {
			var walked bytes.Buffer
			request := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"tools/list","params":{"cursor":%q}}`, requestID, cursor)
			requestID++
			if code := serveMCP(strings.NewReader(request+"\n"), &walked); code != 0 {
				t.Fatalf("server exited with %d", code)
			}
			response = decodeRPC(t, strings.TrimSpace(walked.String()))
		}
		result := response["result"].(map[string]any)
		for _, entry := range result["tools"].([]any) {
			name := entry.(map[string]any)["name"].(string)
			if seen[name] {
				t.Fatalf("tool %s listed twice across pages", name)
			}
			seen[name] = true
		}
		next, _ := result["nextCursor"].(string)
		if next == "" {
			break
		}
		cursor = next
	}
	for _, tool := range agentwire.MCPToolsFor(agentwire.DefaultRegistry) {
		if !seen[tool.Name] {
			t.Fatalf("tool %s missing from the paged surface", tool.Name)
		}
	}
	again := decodeRPC(t, lines[1])["result"].(map[string]any)
	firstOrder := []string{}
	for _, entry := range decodeRPC(t, lines[0])["result"].(map[string]any)["tools"].([]any) {
		firstOrder = append(firstOrder, entry.(map[string]any)["name"].(string))
	}
	for index, entry := range again["tools"].([]any) {
		if entry.(map[string]any)["name"].(string) != firstOrder[index] {
			t.Fatalf("tools/list order is unstable: %v vs %v", firstOrder, again["tools"])
		}
	}
}

func TestMCPToolCallRunsTheRealCapability(t *testing.T) {
	status := fixtureStatus()
	socket := serveOnce(t, func(connection net.Conn) {
		_ = json.NewEncoder(connection).Encode(status)
	})
	var out bytes.Buffer
	request := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"status.get","arguments":{"status-socket":"` + socket + `"}}}`
	if code := serveMCP(strings.NewReader(request+"\n"), &out); code != 0 {
		t.Fatalf("server exited with %d", code)
	}
	response := decodeRPC(t, strings.TrimSpace(out.String()))
	result, _ := response["result"].(map[string]any)
	if isError, _ := result["isError"].(bool); isError {
		t.Fatalf("tool call failed: %v", response)
	}
	payload := mustJSON(t, result["content"])
	if !strings.Contains(payload, "frame cleanup guard active incident=1-2") {
		t.Fatalf("tool call did not return the real envelope: %s", payload)
	}
}

func decodeRPC(t *testing.T, line string) map[string]any {
	t.Helper()
	message := map[string]any{}
	if err := json.Unmarshal([]byte(line), &message); err != nil {
		t.Fatalf("not a JSON-RPC message: %v\n%s", err, line)
	}
	if message["jsonrpc"] != "2.0" {
		t.Fatalf("not JSON-RPC 2.0: %v", message)
	}
	return message
}

func mustJSON(t *testing.T, value any) string {
	t.Helper()
	payload, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(payload)
}
