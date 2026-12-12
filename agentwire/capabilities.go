package agentwire

// DefaultRegistry is the canonical capability registry of the agentic
// surface. Implementations in cmd/ bind to these names; the CLI help, the
// MCP projection, the shipped skill and the wiki are rendered from these
// declarations only. docs/AGENTIC.md defines how to add a capability.
var DefaultRegistry = mustRegistry(
	Capability{
		Name:    "help.show",
		Summary: "Render the exhaustive contract of any command level of the surface.",
		Contract: "Prints the complete help of the surface, of one command group, or of one " +
			"exact capability: contract, every parameter with its constraints, every output " +
			"field with its budget behavior, side effects, invariants, examples and see-also. " +
			"Help is the authoritative contract of the command it describes: an agent must " +
			"read the capability help before a first use of a mutating or administrative " +
			"command, and after every surface upgrade. Unknown group or capability names are " +
			"refused with the list of valid names, never silently redirected.",
		Params: []Param{
			{Name: "target", Kind: "arg", Type: "string", Required: false, Default: "",
				Contract: "Optional dotted capability name (for example status.get) or bare group name " +
					"(for example status). Omitted renders the whole-surface help with the command tree."},
		},
		Outputs: []OutputField{
			{Name: "text", Contract: "The complete help text of the requested level.",
				Budget: "Help is documentation, not product state: it is never aggregated or " +
					"reduced, and printing it consumes context by design. Request one level at a time."},
		},
		SideEffects: Meta,
		Invariants: []string{
			"Help never touches product state and never requires a running broker.",
		},
		Examples: []Example{
			{Command: "videosluice-agent help", Result: "surface overview, output contract and the complete command tree"},
			{Command: "videosluice-agent help status get", Result: "the full contract of status.get including budget behavior"},
		},
		SeeAlso: []string{"skill.show"},
	},
	Capability{
		Name:    "skill.show",
		Summary: "Print the agent skill shipped inside this tool, or its canonical asset path.",
		Contract: "The skill is the long-form guide an agent loads once per task to orient " +
			"inside VideoSluice: surface map, operating discipline, budget rules, safety " +
			"invariants and the path to the navigable wiki. It is compiled into the binary " +
			"and also shipped in the release asset at its canonical path, so it is available " +
			"offline and after installation. With mode=print the complete skill text is " +
			"returned; with mode=path only the asset path is returned, for hosts that load " +
			"skills from disk. The skill is documentation: it is never aggregated or reduced.",
		Params: []Param{
			{Name: "mode", Kind: "arg", Type: "string", Required: false, Default: "print",
				Contract: "print returns the complete skill text; path returns the canonical path " +
					"of the skill file inside the release asset. Any other value is refused."},
		},
		Outputs: []OutputField{
			{Name: "text", Contract: "The complete skill text (mode=print) or its canonical asset path (mode=path).",
				Budget: "Documentation is never aggregated or reduced: load it once per task, not per command."},
		},
		SideEffects: Meta,
		Invariants: []string{
			"The skill text is the same bytes in the binary and in the release asset.",
		},
		Examples: []Example{
			{Command: "videosluice-agent skill", Result: "the complete agent skill for VideoSluice"},
			{Command: "videosluice-agent skill path", Result: "skills/videosluice-agent/SKILL.md inside the release asset"},
		},
		SeeAlso: []string{"help.show"},
	},
	Capability{
		Name:    "status.get",
		Summary: "Read the broker status contract as a bounded aggregate with explicit drill-down.",
		Contract: "Dials the broker status socket and reads its single video-broker.status.v5 " +
			"JSON line, the same contract the embedding supervisor consumes. The default " +
			"response aggregates graph health: global state, the most severe source condition, " +
			"stream progress counters and the presence of a frame cleanup guard, so an agent " +
			"can judge the system in one bounded read. Every source and stream record the " +
			"aggregate did not carry is declared in omitted with exact counts and the exact " +
			"continuation command; requesting --source or --stream returns the complete record " +
			"of exactly that scope in detail. The response reflects one observation instant: " +
			"media state advances continuously, so act on states and counters, not on timing. " +
			"An unreachable or silent socket is an error, never an empty success.",
		Params: []Param{
			{Name: "status-socket", Kind: "flag", Type: "string", Required: true,
				Contract: "Absolute path of the broker status socket (the owner-only control " +
					"endpoint configured in the broker plan). Relative paths are refused."},
			{Name: "source", Kind: "flag", Type: "string", Required: false,
				Contract: "Exact source ID from the status contract. Returns that source's complete " +
					"record in detail alongside the aggregate summary; unknown IDs are refused with " +
					"the valid ID list."},
			{Name: "stream", Kind: "flag", Type: "string", Required: false,
				Contract: "Exact stream ID from the status contract. Returns that stream's complete " +
					"record in detail alongside the aggregate summary; unknown IDs are refused with " +
					"the valid ID list. Mutually exclusive with --source."},
		},
		Outputs: []OutputField{
			{Name: "summary.state", Contract: "Aggregate graph state: running, initializing, degraded or stopped.",
				Budget: "Always present in the summary; the most severe source state wins."},
			{Name: "summary.sources", Contract: "One digest per source: ID and state, for every source of the status contract.",
				Budget: "ID and state only; degraded causes live in summary.attention and complete records are reachable through the omitted continuation commands."},
			{Name: "summary.sources_by_state", Contract: "Source count per state.",
				Budget: "Counts are the aggregate; individual sources are the summary.sources digests."},
			{Name: "summary.attention", Contract: "Bounded list of the conditions that deserve agent attention: degraded sources and any active frame cleanup guard with its remediation.",
				Budget: "One line per condition; the complete records behind them are reachable through the omitted continuation commands."},
			{Name: "summary.streams", Contract: "Bounded per-stream digest: type, clients, frames, drops, disconnects, last-frame age, performance state.",
				Budget: "One line per named stream; counter totals replace history."},
			{Name: "summary.frame_cleanup_guard", Contract: "Active guard identity and remediation, or null when none.",
				Budget: "Always fully present when active: it is the actionable recovery contract."},
			{Name: "detail", Contract: "The complete status record of exactly the requested --source or --stream scope.",
				Budget: "Absent in the aggregate form; complete and unmodified for the requested scope otherwise."},
			{Name: "omitted", Contract: "Declared reduction with total, shown, the exact identifiers of the remainder and the exact continuation command.",
				Budget: "Present whenever the aggregate carries less than the complete contract."},
		},
		SideEffects: ReadOnly,
		Invariants: []string{
			"Read-only: this command never mutates broker state and never holds the socket open.",
			"The status contract is machine truth for one instant; absence of a field means absence of the condition, not a hidden default.",
		},
		Examples: []Example{
			{Command: "videosluice-agent status get --status-socket /run/videosluice/status.sock",
				Result: "envelope with aggregate state, stream counters and any active cleanup guard"},
			{Command: "videosluice-agent status get --status-socket /run/videosluice/status.sock --source front",
				Result: "the complete status record of source front in detail, nothing aggregated"},
		},
		SeeAlso: []string{"routing.read"},
	},
	Capability{
		Name:    "routing.read",
		Summary: "Read catalog, plan and live runtime of the routing control contract.",
		Contract: "Dials the standalone routing control socket and issues the read action of " +
			"video-broker.routing-control.v2, the same contract used by operators and supervisors. " +
			"The aggregate response carries the catalog revision, the count of sources and of " +
			"stream options, the current plan selections and a bounded live runtime digest " +
			"(availability and observed FPS per stream). The complete option catalog is omitted " +
			"by design — it is large and rarely needed for orientation — and omitted.continue " +
			"names the exact command that returns it; --stream returns the complete catalog and " +
			"runtime of exactly that stream in detail. Catalog IDs are opaque on purpose: never " +
			"infer device paths, codecs or hardware policy from them. This command is read-only; " +
			"mutations belong to future capabilities that will require expected_revision.",
		Params: []Param{
			{Name: "routing-control-socket", Kind: "flag", Type: "string", Required: true,
				Contract: "Absolute path of the standalone routing control socket configured on the " +
					"broker command line. Relative paths are refused."},
			{Name: "stream", Kind: "flag", Type: "string", Required: false,
				Contract: "Exact stream ID from the catalog. Returns that stream's complete option " +
					"catalog and live runtime in detail; unknown IDs are refused with the valid ID list."},
		},
		Outputs: []OutputField{
			{Name: "summary.catalog", Contract: "Catalog revision, source count, stream and option counts.",
				Budget: "Counts only; the option lists are always in omitted or in the --stream detail."},
			{Name: "summary.plan", Contract: "Current plan revision and the effective selection per stream.",
				Budget: "One opaque option ID per stream; the option descriptions are not repeated."},
			{Name: "summary.runtime", Contract: "Bounded live digest per stream: source_ref, generation, available, state, target and observed FPS.",
				Budget: "One line per stream; no history, no per-client detail."},
			{Name: "detail", Contract: "The complete catalog and runtime of exactly the requested --stream scope.",
				Budget: "Absent in the aggregate form; complete for the requested stream otherwise."},
			{Name: "omitted", Contract: "Declared reduction with total option count, shown count and the exact continuation command.",
				Budget: "Always present in the aggregate form while the catalog has options."},
		},
		SideEffects: ReadOnly,
		Invariants: []string{
			"Read-only: no mutation is issued and no expected_revision is consumed.",
			"Selections are opaque catalog option IDs; raw paths, codecs and hardware policy are never accepted through this surface.",
		},
		Examples: []Example{
			{Command: "videosluice-agent routing read --routing-control-socket /run/videosluice/routing.sock",
				Result: "envelope with catalog counts, current selections and the live runtime digest"},
			{Command: "videosluice-agent routing read --routing-control-socket /run/videosluice/routing.sock --stream live",
				Result: "the complete option catalog and runtime of the live stream in detail"},
		},
		SeeAlso: []string{"status.get"},
	},
	Capability{
		Name:    "mcp.serve",
		Summary: "Serve this capability registry as a Model Context Protocol server on stdio.",
		Contract: "Runs the MCP transport of the agentic surface on the process standard input and " +
			"output, speaking newline-delimited JSON-RPC 2.0. Every registry capability except the " +
			"transport's own mcp group is projected as one MCP tool: the tool input schema is built " +
			"from the documented parameters and tools/call executes the same implementations the CLI " +
			"uses, returning the videosluice.agentic.envelope.v1 as text content with isError bound " +
			"to the envelope outcome. tools/list is paginated by cursor so a growing surface can " +
			"never flood the client context in one listing, and tool descriptions point to help.show " +
			"for the complete output and budget reference. The agent skill is exposed as the " +
			"resource videosluice://skill. Methods: initialize, ping, tools/list, tools/call, " +
			"resources/list, resources/read; notifications receive no response. The server serves " +
			"one client and exits on end of input.",
		Params: nil,
		Outputs: []OutputField{
			{Name: "jsonrpc stream", Contract: "Newline-delimited JSON-RPC 2.0 messages on stdout, one response per request.",
				Budget: "tools/list returns at most one page of tools per call with nextCursor; tool " +
					"descriptions carry the contract but defer the exhaustive output and budget " +
					"reference to help.show; tools/call returns exactly one envelope."},
		},
		SideEffects: Meta,
		Invariants: []string{
			"The MCP projection never bypasses the registry: a tool exists only for a declared capability.",
			"The mcp group is excluded from tools/list because it is the transport serving that listing.",
		},
		Examples: []Example{
			{Command: "videosluice-agent mcp serve", Result: "an MCP server on stdio exposing every capability as a tool and the skill as a resource"},
		},
		SeeAlso: []string{"help.show", "skill.show"},
	},
)

func mustRegistry(capabilities ...Capability) *Registry {
	registry, err := NewRegistry(capabilities...)
	if err != nil {
		panic(err)
	}
	return registry
}
