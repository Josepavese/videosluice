package agentwire

import "strings"

// MCPTool is the Model Context Protocol projection of one capability.
// The registry remains the only source: the input schema is built from the
// documented parameters and the description carries the contract, never a
// second hand-written summary.
type MCPTool struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
}

// MCPToolPage is one bounded page of tools/list. Tools are projected in
// registry order and paged by cursor so a large surface can never flood a
// client's context in one listing.
type MCPToolPage struct {
	Tools      []MCPTool `json:"tools"`
	NextCursor string    `json:"nextCursor,omitempty"`
}

// MCPPageSize is the number of tools returned by one tools/list page.
const MCPPageSize = 6

// MCPToolFor projects one capability as an MCP tool. The description carries
// the summary, the exhaustive contract, side effects and invariants, and
// points to help.show for the complete output and budget reference: the
// tools listing stays bounded while the full contract is always one call
// away.
func MCPToolFor(capability Capability) MCPTool {
	properties := map[string]any{}
	required := []string{}
	for _, param := range capability.Params {
		properties[param.Name] = map[string]any{
			"type":        mcpJSONType(param.Type),
			"description": param.Contract,
		}
		if param.Required {
			required = append(required, param.Name)
		}
	}
	input := map[string]any{"type": "object", "properties": properties}
	if len(required) > 0 {
		input["required"] = required
	}
	description := capability.Summary + "\n\n" + capability.Contract +
		"\n\nSide effects: " + string(capability.SideEffects) + "."
	if len(capability.Invariants) > 0 {
		description += "\nInvariants: " + strings.Join(capability.Invariants, " ")
	}
	description += "\nComplete output fields and budget behavior: call help.show with target " +
		capability.Name + "."
	return MCPTool{Name: capability.Name, Description: description, InputSchema: input}
}

// MCPToolsFor projects the registry in stable order. The "mcp" group is
// excluded because it is the transport serving this projection itself; the
// exclusion is documented in the capability contract, never silent.
func MCPToolsFor(registry *Registry) []MCPTool {
	tools := []MCPTool{}
	for _, capability := range registry.All() {
		if group, _ := capability.Group(); group == "mcp" {
			continue
		}
		tools = append(tools, MCPToolFor(capability))
	}
	return tools
}

// MCPPage splits a tool listing at the given cursor: the page starts after
// the tool named by the cursor, and NextCursor names the last tool of the
// returned page while more tools remain.
func MCPPage(tools []MCPTool, cursor string) MCPToolPage {
	start := 0
	if cursor != "" {
		for index, tool := range tools {
			if tool.Name == cursor {
				start = index + 1
				break
			}
		}
	}
	end := start + MCPPageSize
	if end > len(tools) {
		end = len(tools)
	}
	page := MCPToolPage{Tools: append([]MCPTool(nil), tools[start:end]...)}
	if end < len(tools) && len(page.Tools) > 0 {
		page.NextCursor = page.Tools[len(page.Tools)-1].Name
	}
	return page
}

func mcpJSONType(paramType string) string {
	switch paramType {
	case "int":
		return "integer"
	case "bool":
		return "boolean"
	default:
		return "string"
	}
}
