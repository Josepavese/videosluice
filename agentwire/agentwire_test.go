package agentwire

import (
	"strings"
	"testing"
)

func TestRegistryRefusesIncompleteCapabilities(t *testing.T) {
	complete := Capability{
		Name: "demo.show", Summary: "Demonstration capability.", Contract: strings.Repeat("contract ", 8),
		Params:      []Param{{Name: "--mode", Kind: "flag", Type: "string", Contract: "accepted mode selection"}},
		Outputs:     []OutputField{{Name: "summary", Contract: "bounded summary", Budget: "counts only"}},
		Examples:    []Example{{Command: "demo show", Result: "the summary"}},
		SideEffects: ReadOnly,
	}
	if _, err := NewRegistry(complete); err != nil {
		t.Fatalf("complete capability refused: %v", err)
	}
	mutations := map[string]func(c Capability) Capability{
		"missing contract": func(c Capability) Capability { c.Contract = "short"; return c },
		"missing summary":  func(c Capability) Capability { c.Summary = ""; return c },
		"missing outputs":  func(c Capability) Capability { c.Outputs = nil; return c },
		"output without budget": func(c Capability) Capability {
			c.Outputs = []OutputField{{Name: "summary", Contract: "bounded summary of the state"}}
			return c
		},
		"param undocumented": func(c Capability) Capability {
			c.Params = []Param{{Name: "--x", Kind: "flag", Type: "string", Contract: "x"}}
			return c
		},
		"missing examples":    func(c Capability) Capability { c.Examples = nil; return c },
		"invalid side effect": func(c Capability) Capability { c.SideEffects = "sometimes"; return c },
		"duplicate name":      func(c Capability) Capability { return c },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			mutated := mutate(complete)
			if name == "duplicate name" {
				if _, err := NewRegistry(complete, mutated); err == nil {
					t.Fatal("duplicate capability accepted")
				}
				return
			}
			if _, err := NewRegistry(mutated); err == nil {
				t.Fatalf("incomplete capability %q accepted", name)
			}
		})
	}
	unknownSeeAlso := complete
	unknownSeeAlso.SeeAlso = []string{"demo.missing"}
	if _, err := NewRegistry(unknownSeeAlso); err == nil {
		t.Fatal("unknown see-also reference accepted")
	}
}

func TestHelpIsExhaustiveAtEveryLevel(t *testing.T) {
	registry := DefaultRegistry
	root := RenderRootHelp(registry, "tool")
	for _, expected := range []string{Schema, EnvelopeSchema, "omitted", "COMMAND GROUPS", "status", "routing"} {
		if !strings.Contains(root, expected) {
			t.Fatalf("root help misses %q", expected)
		}
	}
	group := mustRenderGroup(t, registry, "status")
	if !strings.Contains(group, "status get") || !strings.Contains(group, "help status get") {
		t.Fatalf("group help is not navigable: %s", group)
	}
	if _, err := RenderGroupHelp(registry, "tool", "missing"); err == nil {
		t.Fatal("unknown group help was invented")
	}
	for _, capability := range registry.All() {
		help := RenderCapabilityHelp(registry, "tool", capability)
		// Help wraps prose across lines: compare on normalized whitespace so
		// the exhaustive text is proven present, not defeated by formatting.
		flat := strings.Join(strings.Fields(help), " ")
		for _, expected := range []string{capability.Summary, "CONTRACT", "SIDE EFFECTS", "PARAMETERS", "OUTPUT", "EXAMPLES", "budget:"} {
			if !strings.Contains(flat, expected) {
				t.Fatalf("help of %s misses %q", capability.Name, expected)
			}
		}
		for _, param := range capability.Params {
			if !strings.Contains(flat, param.Name) || !strings.Contains(flat, strings.Join(strings.Fields(param.Contract), " ")) {
				t.Fatalf("help of %s misses parameter %s", capability.Name, param.Name)
			}
		}
		for _, output := range capability.Outputs {
			if !strings.Contains(flat, output.Name) {
				t.Fatalf("help of %s misses output %s", capability.Name, output.Name)
			}
		}
		if len(capability.Invariants) > 0 && !strings.Contains(flat, "INVARIANTS") {
			t.Fatalf("help of %s misses its invariants", capability.Name)
		}
	}
}

func TestEnvelopeDeclaresEveryReduction(t *testing.T) {
	envelope, err := NewEnvelope("demo.show", map[string]int{"count": 1})
	if err != nil {
		t.Fatal(err)
	}
	if envelope.Schema != EnvelopeSchema || !envelope.OK || envelope.Omitted != nil {
		t.Fatalf("unexpected base envelope: %+v", envelope)
	}
	reductions := map[string]Omitted{
		"no counts":        {Reason: "records", Shown: 0, Total: 0, Continue: "demo show --id x"},
		"not a reduction":  {Reason: "records", Shown: 2, Total: 2, Continue: "demo show --id x"},
		"no continuation":  {Reason: "records", Shown: 0, Total: 2},
		"targets mismatch": {Reason: "records", Shown: 0, Total: 3, Targets: []string{"--id a"}, Continue: "demo show --id a"},
	}
	for name, omission := range reductions {
		if _, err := envelope.WithOmission(omission); err == nil {
			t.Fatalf("invalid reduction %q accepted", name)
		}
	}
	declared, err := envelope.WithOmission(Omitted{
		Reason: "records", Shown: 1, Total: 3, Targets: []string{"--id b", "--id c"}, Continue: "demo show --id b",
	})
	if err != nil {
		t.Fatalf("valid reduction refused: %v", err)
	}
	if declared.Omitted == nil || declared.Omitted.Continue != "demo show --id b" {
		t.Fatalf("reduction not declared: %+v", declared.Omitted)
	}
	detailed, err := declared.WithDetail(map[string]string{"id": "b"})
	if err != nil || len(detailed.Detail) == 0 {
		t.Fatalf("detail not attached: %v", err)
	}
	failed, err := Fail("demo.show", map[string]string{"command": "demo.show"},
		&CommandError{Code: "refused", Message: "no"})
	if err != nil || failed.OK || failed.Error == nil || failed.Error.Code != "refused" {
		t.Fatalf("failure envelope is not machine readable: %+v", failed)
	}
}

func mustRenderGroup(t *testing.T, registry *Registry, group string) string {
	t.Helper()
	text, err := RenderGroupHelp(registry, "tool", group)
	if err != nil {
		t.Fatal(err)
	}
	return text
}
