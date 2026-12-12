// Package agentwire is the versioned agentic control protocol of VideoSluice.
//
// It is the single source of truth for every agentic capability: name,
// exhaustive contract, parameters, outputs, side effects, invariants, budget
// behavior and examples are declared once here. The CLI, the MCP projection,
// the shipped skill and the agent wiki are projections of this registry; a
// new product function is developed by adding one registry entry plus its
// implementation, following docs/AGENTIC.md. Help text is never maintained
// anywhere else.
//
// Context budget is part of the contract: commands return an Envelope whose
// Summary is bounded and aggregated, and every reduction is declared in
// Omitted with exact counts and the exact command that retrieves the rest.
// Silent truncation violates the protocol.
package agentwire

import (
	"fmt"
	"sort"
	"strings"
)

const (
	// Schema identifies the capability registry contract itself.
	Schema = "videosluice.agentic.v1"
	// EnvelopeSchema identifies the output envelope of every command.
	EnvelopeSchema = "videosluice.agentic.envelope.v1"
)

// SideEffect classifies what a capability may do beyond reading.
type SideEffect string

const (
	// ReadOnly never changes product state.
	ReadOnly SideEffect = "read-only"
	// Mutating changes product state through the owning contract, with its
	// transaction and CAS rules; never a direct file or process write.
	Mutating SideEffect = "mutating"
	// Administrative runs a documented administrative procedure whose effects
	// are bounded by that procedure (for example guard recovery).
	Administrative SideEffect = "administrative"
	// Meta serves the surface itself (help, skill) without touching the product.
	Meta SideEffect = "meta"
)

// Param documents one capability parameter exhaustively.
type Param struct {
	Name       string
	Kind       string // flag, arg or env
	Type       string // string, int, bool, duration, json
	Required   bool
	Default    string
	Repeatable bool
	Contract   string // meaning, accepted values, constraints, refusal rules
}

// OutputField documents one envelope field and its budget behavior.
type OutputField struct {
	Name     string // envelope location, e.g. "summary.state" or "detail.sources"
	Contract string
	Budget   string // how the field is aggregated or reduced, and its drill-down
}

// Example is a concrete invocation with its observable outcome.
type Example struct {
	Command string
	Result  string
}

// Capability is one complete agentic capability contract.
type Capability struct {
	Name        string // dotted, e.g. "status.get": <group>.<verb>
	Summary     string // one line for listings
	Contract    string // exhaustive behavior, refusals and outcomes
	Params      []Param
	Outputs     []OutputField
	SideEffects SideEffect
	Invariants  []string // safety, CAS and ownership rules the agent must respect
	Examples    []Example
	SeeAlso     []string // other capability names
}

// Group returns the capability's command group and verb.
func (c Capability) Group() (group, verb string) {
	group, verb, _ = strings.Cut(c.Name, ".")
	return group, verb
}

// Registry is a complete capability set with stable ordering.
type Registry struct {
	capabilities []Capability
	byName       map[string]Capability
}

// NewRegistry validates and registers the given capabilities.
func NewRegistry(capabilities ...Capability) (*Registry, error) {
	registry := &Registry{byName: map[string]Capability{}}
	registry.capabilities = append(registry.capabilities, capabilities...)
	sort.Slice(registry.capabilities, func(i, j int) bool {
		return registry.capabilities[i].Name < registry.capabilities[j].Name
	})
	for _, capability := range registry.capabilities {
		if err := validateCapability(capability); err != nil {
			return nil, err
		}
		if _, duplicate := registry.byName[capability.Name]; duplicate {
			return nil, fmt.Errorf("capability %s is registered twice", capability.Name)
		}
		registry.byName[capability.Name] = capability
	}
	for _, capability := range registry.capabilities {
		for _, name := range capability.SeeAlso {
			if _, ok := registry.byName[name]; !ok {
				return nil, fmt.Errorf("capability %s references unknown see-also %s", capability.Name, name)
			}
		}
	}
	return registry, nil
}

// Get returns one capability by exact name.
func (r *Registry) Get(name string) (Capability, bool) {
	capability, ok := r.byName[name]
	return capability, ok
}

// All returns every capability in stable order.
func (r *Registry) All() []Capability {
	return append([]Capability(nil), r.capabilities...)
}

// Groups returns the group names in stable order.
func (r *Registry) Groups() []string {
	seen := map[string]bool{}
	groups := []string{}
	for _, capability := range r.capabilities {
		group, _ := capability.Group()
		if !seen[group] {
			seen[group] = true
			groups = append(groups, group)
		}
	}
	sort.Strings(groups)
	return groups
}

// Group returns every capability of one group in stable order.
func (r *Registry) Group(group string) []Capability {
	members := []Capability{}
	for _, capability := range r.capabilities {
		if nameGroup, _ := capability.Group(); nameGroup == group {
			members = append(members, capability)
		}
	}
	return members
}

// validateCapability enforces the protocol's documentation completeness:
// an undocumented contract, parameter, output or budget is a build failure,
// never an omitted help section.
func validateCapability(capability Capability) error {
	name := capability.Name
	if name == "" || !strings.Contains(name, ".") {
		return fmt.Errorf("capability name %q must be <group>.<verb>", name)
	}
	if strings.TrimSpace(capability.Summary) == "" || strings.Contains(capability.Summary, "\n") {
		return fmt.Errorf("capability %s needs a one-line summary", name)
	}
	if len(capability.Contract) < 40 {
		return fmt.Errorf("capability %s needs an exhaustive contract", name)
	}
	switch capability.SideEffects {
	case ReadOnly, Mutating, Administrative, Meta:
	default:
		return fmt.Errorf("capability %s has invalid side effect %q", name, capability.SideEffects)
	}
	if len(capability.Outputs) == 0 {
		return fmt.Errorf("capability %s documents no output", name)
	}
	for _, output := range capability.Outputs {
		if output.Name == "" || len(output.Contract) < 10 {
			return fmt.Errorf("capability %s has undocumented output %q", name, output.Name)
		}
		if output.Budget == "" {
			return fmt.Errorf("capability %s output %s declares no budget behavior", name, output.Name)
		}
	}
	seen := map[string]bool{}
	for _, param := range capability.Params {
		if param.Name == "" || param.Kind == "" || param.Type == "" {
			return fmt.Errorf("capability %s has an unnamed parameter", name)
		}
		if len(param.Contract) < 10 {
			return fmt.Errorf("capability %s parameter %s is undocumented", name, param.Name)
		}
		if seen[param.Name] {
			return fmt.Errorf("capability %s parameter %s is declared twice", name, param.Name)
		}
		seen[param.Name] = true
	}
	if len(capability.Examples) == 0 {
		return fmt.Errorf("capability %s has no example", name)
	}
	for _, example := range capability.Examples {
		if example.Command == "" || example.Result == "" {
			return fmt.Errorf("capability %s has an incomplete example", name)
		}
	}
	return nil
}
