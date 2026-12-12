package agentwire

import (
	"fmt"
	"strings"
)

// RenderRootHelp is the exhaustive entry help of the surface: orientation,
// command tree, and the output budget contract the agent must rely on.
func RenderRootHelp(registry *Registry, invocation string) string {
	var out strings.Builder
	fmt.Fprintf(&out, "%s — agentic control surface of VideoSluice (protocol %s)\n\n", invocation, Schema)
	out.WriteString("Every capability is a complete contract: run help on any level for\n" +
		"parameters, outputs, side effects, invariants, budget behavior and examples.\n\n")
	out.WriteString("OUTPUT CONTRACT (" + EnvelopeSchema + ")\n" +
		"  summary   bounded and aggregated; always safe for the agent context\n" +
		"  detail    complete data of exactly the requested scope\n" +
		"  omitted   declared reduction: exact counts and the exact command that\n" +
		"            retrieves the remainder; silent truncation never happens\n" +
		"  error     machine-readable failure with code and message\n\n")
	out.WriteString("COMMAND GROUPS\n")
	for _, group := range registry.Groups() {
		members := registry.Group(group)
		fmt.Fprintf(&out, "  %-10s %s\n", group, members[0].Summary)
		for _, member := range members[1:] {
			fmt.Fprintf(&out, "  %-10s %s\n", "", member.Summary)
		}
		fmt.Fprintf(&out, "  %-10s (help: %s help %s)\n\n", "", invocation, group)
	}
	fmt.Fprintf(&out, "SKILL\n"+
		"  %s skill print   the complete agent skill shipped with this tool\n"+
		"  %s skill path    its canonical path inside the release asset\n", invocation, invocation)
	return out.String()
}

// RenderGroupHelp lists every capability of one group with its summary and
// the exact path to the full contract.
func RenderGroupHelp(registry *Registry, invocation, group string) (string, error) {
	members := registry.Group(group)
	if len(members) == 0 {
		return "", fmt.Errorf("unknown command group %q", group)
	}
	var out strings.Builder
	fmt.Fprintf(&out, "%s %s — command group\n\n", invocation, group)
	for _, capability := range members {
		_, verb := capability.Group()
		fmt.Fprintf(&out, "  %s %s %s\n      %s\n      full contract: %s help %s %s\n\n",
			invocation, group, verb, capability.Summary, invocation, group, verb)
	}
	return out.String(), nil
}

// RenderCapabilityHelp is the exhaustive contract of one capability: every
// parameter, every output field with its budget behavior, side effects,
// invariants and examples. Nothing the agent needs lives outside this text.
func RenderCapabilityHelp(registry *Registry, invocation string, capability Capability) string {
	group, verb := capability.Group()
	var out strings.Builder
	fmt.Fprintf(&out, "%s %s %s — %s\n\n", invocation, group, verb, capability.Summary)
	out.WriteString("CONTRACT\n" + wrap(capability.Contract, 76, "") + "\n\n")
	fmt.Fprintf(&out, "SIDE EFFECTS: %s\n", capability.SideEffects)
	if len(capability.Invariants) > 0 {
		out.WriteString("INVARIANTS (the agent must respect them)\n")
		for _, invariant := range capability.Invariants {
			fmt.Fprintf(&out, "  - %s\n", wrap(invariant, 72, "      "))
		}
	}
	out.WriteString("\nPARAMETERS\n")
	if len(capability.Params) == 0 {
		out.WriteString("  (none)\n")
	}
	for _, param := range capability.Params {
		required := ""
		if param.Required {
			required = " required"
		}
		repeatable := ""
		if param.Repeatable {
			repeatable = " repeatable"
		}
		definition := ""
		if param.Default != "" {
			definition = fmt.Sprintf(" default=%q", param.Default)
		}
		display := param.Name
		if param.Kind == "flag" {
			display = "--" + display
		}
		fmt.Fprintf(&out, "  %s (%s %s%s%s%s)\n", display, param.Kind, param.Type, required, repeatable, definition)
		fmt.Fprintf(&out, "      %s\n", wrap(param.Contract, 72, "      "))
	}
	out.WriteString("\nOUTPUT (envelope " + EnvelopeSchema + ")\n")
	for _, output := range capability.Outputs {
		fmt.Fprintf(&out, "  %s\n      %s\n      budget: %s\n", output.Name, wrap(output.Contract, 72, "      "), wrap(output.Budget, 72, "      "))
	}
	out.WriteString("\nEXAMPLES\n")
	for _, example := range capability.Examples {
		fmt.Fprintf(&out, "  $ %s\n    -> %s\n", example.Command, wrap(example.Result, 72, "    -> "))
	}
	if len(capability.SeeAlso) > 0 {
		out.WriteString("\nSEE ALSO\n")
		for _, name := range capability.SeeAlso {
			other, ok := registry.Get(name)
			summary := ""
			if ok {
				summary = " — " + other.Summary
			}
			fmt.Fprintf(&out, "  %s help %s%s\n", invocation, name, summary)
		}
	}
	return out.String()
}

func wrap(text string, width int, indent string) string {
	words := strings.Fields(text)
	if len(words) == 0 {
		return ""
	}
	var out strings.Builder
	line := 0
	for _, word := range words {
		if line > 0 && line+1+len(word) > width {
			out.WriteString("\n" + indent)
			line = len(indent)
		} else if line > 0 {
			out.WriteString(" ")
			line++
		}
		out.WriteString(word)
		line += len(word)
	}
	return out.String()
}
