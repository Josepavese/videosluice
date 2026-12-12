package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/Josepavese/videosluice/agentwire"
	agentskill "github.com/Josepavese/videosluice/skills/videosluice-agent"
)

// mcpProtocolVersions are the MCP specification revisions this server can
// negotiate; a client asking for another revision receives the current one.
var mcpProtocolVersions = []string{"2025-06-18", "2025-03-26", "2024-11-05"}

const (
	mcpSkillURI  = "videosluice://skill"
	mcpSkillMIME = "text/markdown"
)

type mcpRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type mcpResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *mcpRPCError    `json:"error,omitempty"`
}

type mcpRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// serveMCP runs the MCP transport over one stream pair. Every tool call goes
// through the same execute binding as the CLI: one implementation, two
// projections, one envelope contract.
func serveMCP(in io.Reader, out io.Writer) int {
	reader := bufio.NewReader(in)
	encoder := json.NewEncoder(out)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) == 0 {
			if err != nil {
				return 0 // clean end of input: the client is gone
			}
			continue
		}
		var request mcpRequest
		if unmarshalErr := json.Unmarshal(line, &request); unmarshalErr != nil {
			_ = encoder.Encode(mcpResponse{JSONRPC: "2.0", ID: json.RawMessage("null"),
				Error: &mcpRPCError{Code: -32700, Message: "parse error"}})
			continue
		}
		if request.ID == nil {
			continue // notification: JSON-RPC forbids a response
		}
		response := mcpResponse{JSONRPC: "2.0", ID: request.ID}
		result, rpcErr := dispatchMCP(request)
		response.Result, response.Error = result, rpcErr
		if err := encoder.Encode(response); err != nil {
			return 1
		}
	}
}

func dispatchMCP(request mcpRequest) (any, *mcpRPCError) {
	switch request.Method {
	case "initialize":
		return mcpInitialize(request.Params), nil
	case "ping":
		return map[string]any{}, nil
	case "tools/list":
		return mcpToolsList(request.Params), nil
	case "tools/call":
		return mcpToolsCall(request.Params)
	case "resources/list":
		return map[string]any{"resources": []map[string]any{{
			"uri": mcpSkillURI, "name": "VideoSluice agent skill",
			"description": "Orientation, budget discipline and safety invariants for governing VideoSluice.",
			"mimeType":    mcpSkillMIME,
		}}}, nil
	case "resources/read":
		return mcpResourcesRead(request.Params)
	}
	return nil, &mcpRPCError{Code: -32601, Message: fmt.Sprintf("method %q is not supported", request.Method)}
}

func mcpInitialize(params json.RawMessage) map[string]any {
	requested := struct {
		ProtocolVersion string `json:"protocolVersion"`
	}{}
	_ = json.Unmarshal(params, &requested)
	version := mcpProtocolVersions[len(mcpProtocolVersions)-1]
	for _, supported := range mcpProtocolVersions {
		if requested.ProtocolVersion == supported {
			version = supported
			break
		}
	}
	return map[string]any{
		"protocolVersion": version,
		"capabilities": map[string]any{
			"tools":     map[string]any{"listChanged": false},
			"resources": map[string]any{"subscribe": false, "listChanged": false},
		},
		"serverInfo": map[string]any{"name": invocation, "version": agentwire.Schema},
	}
}

func mcpToolsList(params json.RawMessage) map[string]any {
	requested := struct {
		Cursor string `json:"cursor"`
	}{}
	_ = json.Unmarshal(params, &requested)
	page := agentwire.MCPPage(agentwire.MCPToolsFor(agentwire.DefaultRegistry), requested.Cursor)
	result := map[string]any{"tools": page.Tools}
	if page.NextCursor != "" {
		result["nextCursor"] = page.NextCursor
	}
	return result
}

func mcpToolsCall(params json.RawMessage) (any, *mcpRPCError) {
	requested := struct {
		Name      string                     `json:"name"`
		Arguments map[string]json.RawMessage `json:"arguments"`
	}{}
	if err := json.Unmarshal(params, &requested); err != nil {
		return nil, &mcpRPCError{Code: -32602, Message: "invalid params: " + err.Error()}
	}
	capability, ok := agentwire.DefaultRegistry.Get(requested.Name)
	if !ok || requested.Name == "mcp.serve" {
		return nil, &mcpRPCError{Code: -32602, Message: fmt.Sprintf("unknown tool %q", requested.Name)}
	}
	arguments, err := mcpArguments(requested.Arguments)
	if err != nil {
		return nil, &mcpRPCError{Code: -32602, Message: "invalid params: " + err.Error()}
	}
	if capability.Name == "help.show" || capability.Name == "skill.show" || capability.Name == "wiki.show" {
		return mcpMetaTool(capability.Name, arguments), nil
	}
	envelope, err := execute(capability.Name, arguments)
	if err != nil {
		envelope = mustFail(capability.Name, err)
	}
	payload, marshalErr := json.Marshal(envelope)
	if marshalErr != nil {
		return nil, &mcpRPCError{Code: -32603, Message: "envelope is not serializable"}
	}
	return map[string]any{
		"content": []map[string]any{{"type": "text", "text": string(payload)}},
		"isError": !envelope.OK,
	}, nil
}

// mcpArguments normalizes MCP tool arguments to the surface's parameter
// strings: scalars pass through and arrays (repeatable parameters) are
// comma-joined exactly as the CLI parameter parser accumulates them.
func mcpArguments(raw map[string]json.RawMessage) (map[string]string, error) {
	arguments := map[string]string{}
	for name, value := range raw {
		var scalar string
		if err := json.Unmarshal(value, &scalar); err == nil {
			arguments[name] = scalar
			continue
		}
		var list []string
		if err := json.Unmarshal(value, &list); err == nil {
			arguments[name] = strings.Join(list, ",")
			continue
		}
		var text any
		if err := json.Unmarshal(value, &text); err != nil {
			return nil, fmt.Errorf("argument %q is not valid JSON", name)
		}
		encoded, err := json.Marshal(text)
		if err != nil {
			return nil, fmt.Errorf("argument %q is not representable", name)
		}
		arguments[name] = string(encoded)
	}
	return arguments, nil
}

// mcpMetaTool serves the surface's own documentation capabilities through
// MCP: help renders from the registry exactly as the CLI does.
func mcpMetaTool(name string, arguments map[string]string) map[string]any {
	text := ""
	switch name {
	case "help.show":
		target := arguments["target"]
		if target == "" {
			text = agentwire.RenderRootHelp(agentwire.DefaultRegistry, invocation)
		} else if capability, ok := agentwire.DefaultRegistry.Get(target); ok {
			text = agentwire.RenderCapabilityHelp(agentwire.DefaultRegistry, invocation, capability)
		} else if rendered, err := agentwire.RenderGroupHelp(agentwire.DefaultRegistry, invocation, target); err == nil {
			text = rendered
		} else {
			text = fmt.Sprintf("unknown help target %q; run help.show without target for the command tree", target)
		}
	case "skill.show":
		text = agentskill.Text
		if arguments["mode"] == "path" {
			text = agentskill.AssetPath
		}
	case "wiki.show":
		rendered, err := agentwire.RenderWiki(agentwire.DefaultRegistry, invocation, arguments["page"])
		text = rendered
		if err != nil {
			text = fmt.Sprintf("unknown wiki page %q; run wiki.show with page root for the index", arguments["page"])
		}
	}
	return map[string]any{
		"content": []map[string]any{{"type": "text", "text": text}},
		"isError": false,
	}
}

func mcpResourcesRead(params json.RawMessage) (any, *mcpRPCError) {
	requested := struct {
		URI string `json:"uri"`
	}{}
	if err := json.Unmarshal(params, &requested); err != nil || strings.TrimSpace(requested.URI) == "" {
		return nil, &mcpRPCError{Code: -32602, Message: "invalid params: a resource uri is required"}
	}
	if requested.URI != mcpSkillURI {
		return nil, &mcpRPCError{Code: -32602, Message: fmt.Sprintf("unknown resource %q", requested.URI)}
	}
	return map[string]any{"contents": []map[string]any{{
		"uri": mcpSkillURI, "mimeType": mcpSkillMIME, "text": agentskill.Text,
	}}}, nil
}
