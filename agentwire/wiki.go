package agentwire

import (
	"fmt"
	"sort"
	"strings"
)

// RenderWiki renders one navigable wiki page of the agentic surface. The wiki
// is generated from the registry at request time: it adds navigation only and
// never restates a contract, so one fact has one source. Pages:
//   - "" or "root": the index and orientation map;
//   - "<group>": the group page (its capabilities, navigable);
//   - "<group>.<verb>": the capability page (the complete contract) with its
//     see-also links as wiki targets.
func RenderWiki(registry *Registry, invocation string, page string) (string, error) {
	switch {
	case page == "" || page == "root":
		return renderWikiRoot(registry, invocation), nil
	case strings.Contains(page, "."):
		capability, ok := registry.Get(page)
		if !ok {
			return "", fmt.Errorf("unknown wiki page %q", page)
		}
		return renderWikiCapability(registry, invocation, capability), nil
	default:
		members := registry.Group(page)
		if len(members) == 0 {
			return "", fmt.Errorf("unknown wiki page %q", page)
		}
		return renderWikiGroup(registry, invocation, page, members), nil
	}
}

func renderWikiRoot(registry *Registry, invocation string) string {
	var out strings.Builder
	fmt.Fprintf(&out, "VideoSluice agent wiki — index\n\n")
	fmt.Fprintf(&out, "This wiki is generated from the capability registry (%s) at\n", Schema)
	fmt.Fprintf(&out, "request time: every page leads to the complete contract of one command,\n")
	fmt.Fprintf(&out, "and no fact is restated away from its source. Read one page at a time;\n")
	fmt.Fprintf(&out, "every command answers with the bounded envelope %s.\n\n", EnvelopeSchema)
	fmt.Fprintf(&out, "PAGES\n")
	for _, group := range registry.Groups() {
		members := registry.Group(group)
		fmt.Fprintf(&out, "  %s (%d capabilities)\n", group, len(members))
		for _, capability := range members {
			fmt.Fprintf(&out, "    %s — %s\n", capability.Name, capability.Summary)
		}
		fmt.Fprintf(&out, "    wiki page: %s show <page> %s\n\n", invocation, group)
	}
	fmt.Fprintf(&out, "PRODUCT DOCUMENTATION (shipped in the release asset)\n")
	fmt.Fprintf(&out, "  PROTOCOL.md, docs/ARCHITECTURE.md, docs/GOVERNANCE.md, docs/VERIFICATION.md\n")
	fmt.Fprintf(&out, "  tools/README.md — administrative tools and the embedding integration contract\n")
	fmt.Fprintf(&out, "  skills/videosluice-agent/SKILL.md — the agent skill for this surface\n")
	return out.String()
}

func renderWikiGroup(registry *Registry, invocation, group string, members []Capability) string {
	var out strings.Builder
	fmt.Fprintf(&out, "Wiki page %s — %d capabilities\n\n", group, len(members))
	fmt.Fprintf(&out, "Each entry is one command of the %s group. Run\n", group)
	fmt.Fprintf(&out, "%s help %s <verb> for its complete contract or\n", invocation, group)
	fmt.Fprintf(&out, "%s wiki show %s.<verb> for its wiki page.\n\n", invocation, group)
	for _, capability := range members {
		fmt.Fprintf(&out, "  %s\n      %s\n      wiki page: %s show %s\n\n", capability.Name, capability.Summary, invocation, capability.Name)
	}
	fmt.Fprintf(&out, "Index: %s wiki show root\n", invocation)
	return out.String()
}

func renderWikiCapability(registry *Registry, invocation string, capability Capability) string {
	var out strings.Builder
	fmt.Fprintf(&out, "Wiki page %s\n\n", capability.Name)
	out.WriteString(RenderCapabilityHelp(registry, invocation, capability))
	out.WriteString("\nWIKI NAVIGATION\n")
	group, _ := capability.Group()
	fmt.Fprintf(&out, "  group page: %s wiki show %s\n", invocation, group)
	sort.Strings(capability.SeeAlso)
	for _, reference := range capability.SeeAlso {
		fmt.Fprintf(&out, "  see also:   %s wiki show %s\n", invocation, reference)
	}
	fmt.Fprintf(&out, "  index:      %s wiki show root\n", invocation)
	return out.String()
}
