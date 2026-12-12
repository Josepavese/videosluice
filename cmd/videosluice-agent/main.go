// Command videosluice-agent is the agentic control surface of VideoSluice.
//
// Every capability it exposes is declared in the agentwire registry, which is
// also the single source of the help text printed here: the CLI, the future
// MCP projection and the shipped skill never maintain separate descriptions.
// Outputs follow the videosluice.agentic.envelope.v1 contract: bounded
// aggregates, explicit omissions with exact continuation commands, no silent
// truncation.
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"

	"github.com/Josepavese/videosluice/agentwire"
	agentskill "github.com/Josepavese/videosluice/skills/videosluice-agent"
)

const invocation = "videosluice-agent"

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stdout, agentwire.RenderRootHelp(agentwire.DefaultRegistry, invocation))
		return 0
	}
	switch args[0] {
	case "help":
		return runHelp(args[1:], stdout, stderr)
	case "skill":
		return runSkill(args[1:], stdout, stderr)
	}
	capability, ok := resolveCapability(args)
	if !ok {
		fmt.Fprintf(stderr, "unknown command %q\n\nrun: %s help\n", args[0], invocation)
		return 2
	}
	params, err := parseParams(capability, args[2:])
	if err != nil {
		fmt.Fprintf(stderr, "refused: %v\n\nrun: %s help %s\n", err, invocation, capability.Name)
		return 2
	}
	if capability.Name == "mcp.serve" {
		return serveMCP(os.Stdin, stdout)
	}
	if capability.Name == "wiki.show" {
		page, err := agentwire.RenderWiki(agentwire.DefaultRegistry, invocation, params["page"])
		if err != nil {
			fmt.Fprintf(stderr, "refused: %v\n\nrun: %s help wiki.show\n", err, invocation)
			return 2
		}
		fmt.Fprint(stdout, page)
		return 0
	}
	envelope, err := execute(capability.Name, params)
	if err != nil {
		envelope = mustFail(capability.Name, err)
	}
	payload, err := json.Marshal(envelope)
	if err != nil {
		fmt.Fprintf(stderr, "envelope is not serializable: %v\n", err)
		return 1
	}
	fmt.Fprintln(stdout, string(payload))
	if !envelope.OK {
		return 1
	}
	return 0
}

func runHelp(args []string, stdout, stderr io.Writer) int {
	registry := agentwire.DefaultRegistry
	switch len(args) {
	case 0:
		fmt.Fprint(stdout, agentwire.RenderRootHelp(registry, invocation))
		return 0
	case 1:
		if text, err := agentwire.RenderGroupHelp(registry, invocation, args[0]); err == nil {
			fmt.Fprint(stdout, text)
			return 0
		}
		if capability, ok := registry.Get(args[0]); ok {
			fmt.Fprint(stdout, agentwire.RenderCapabilityHelp(registry, invocation, capability))
			return 0
		}
	case 2:
		if capability, ok := registry.Get(args[0] + "." + args[1]); ok {
			fmt.Fprint(stdout, agentwire.RenderCapabilityHelp(registry, invocation, capability))
			return 0
		}
	}
	fmt.Fprintf(stderr, "unknown help target %q\n\nrun: %s help\n", args, invocation)
	return 2
}

func runSkill(args []string, stdout, stderr io.Writer) int {
	mode := "print"
	if len(args) > 1 {
		fmt.Fprintf(stderr, "skill takes at most one mode argument\n\nrun: %s help skill.show\n", invocation)
		return 2
	}
	if len(args) == 1 {
		mode = args[0]
	}
	switch mode {
	case "print":
		fmt.Fprint(stdout, agentskill.Text)
		return 0
	case "path":
		fmt.Fprintln(stdout, agentskill.AssetPath)
		return 0
	}
	fmt.Fprintf(stderr, "unknown skill mode %q (accepted: print, path)\n\nrun: %s help skill.show\n", mode, invocation)
	return 2
}

// resolveCapability binds <group> <verb> arguments to one registry entry.
func resolveCapability(args []string) (agentwire.Capability, bool) {
	if len(args) < 2 {
		return agentwire.Capability{}, false
	}
	return agentwire.DefaultRegistry.Get(args[0] + "." + args[1])
}

// parseParams builds the capability's parameters from its registry contract.
// An undocumented flag can not be parsed: the registry is the contract.
func parseParams(capability agentwire.Capability, args []string) (map[string]string, error) {
	params := map[string]string{}
	positional := []string{}
	for i := 0; i < len(args); i++ {
		argument := args[i]
		if len(argument) > 2 && argument[:2] == "--" {
			spec, ok := findParam(capability, argument[2:])
			if !ok {
				return nil, fmt.Errorf("unknown parameter %q", argument)
			}
			if spec.Type == "bool" {
				params[spec.Name] = "true"
				continue
			}
			if i+1 >= len(args) {
				return nil, fmt.Errorf("parameter %q requires a %s value", argument, spec.Type)
			}
			i++
			if previous, duplicate := params[spec.Name]; duplicate {
				if !spec.Repeatable {
					return nil, fmt.Errorf("parameter %q is not repeatable (already %q)", argument, previous)
				}
				params[spec.Name] = previous + "," + args[i]
				continue
			}
			params[spec.Name] = args[i]
			continue
		}
		positional = append(positional, argument)
	}
	for _, spec := range capability.Params {
		if spec.Kind != "arg" {
			continue
		}
		if len(positional) > 0 {
			params[spec.Name], positional = positional[0], positional[1:]
		} else if spec.Required {
			return nil, fmt.Errorf("required argument %s is missing", spec.Name)
		} else {
			params[spec.Name] = spec.Default
		}
	}
	if len(positional) > 0 {
		return nil, fmt.Errorf("unexpected argument %q", positional[0])
	}
	for _, spec := range capability.Params {
		if spec.Required && spec.Kind == "flag" && params[spec.Name] == "" {
			return nil, fmt.Errorf("required parameter --%s is missing", spec.Name)
		}
	}
	return params, nil
}

func findParam(capability agentwire.Capability, name string) (agentwire.Param, bool) {
	for _, spec := range capability.Params {
		if spec.Kind == "flag" && spec.Name == name {
			return spec, true
		}
	}
	return agentwire.Param{}, false
}

func mustFail(command string, err error) agentwire.Envelope {
	envelope, ferr := agentwire.Fail(command, map[string]string{"command": command},
		&agentwire.CommandError{Code: "command_failed", Message: err.Error()})
	if ferr != nil {
		fmt.Fprintln(os.Stderr, ferr)
		os.Exit(1)
	}
	return envelope
}
