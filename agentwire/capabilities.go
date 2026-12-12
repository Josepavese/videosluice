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
	Capability{
		Name:    "wiki.show",
		Summary: "Navigate the generated wiki of the agentic surface, one page at a time.",
		Contract: "Renders one navigable wiki page generated from the capability registry at " +
			"request time: the index and orientation map (root), a group page listing its " +
			"capabilities, or a capability page carrying that capability's complete contract with " +
			"its see-also links as wiki targets. The wiki adds navigation only and never restates " +
			"a contract away from its source, so every fact has one owner. Documentation is never " +
			"aggregated: one call returns exactly one page and the index lists every page. Unknown " +
			"pages are refused with the valid page map. Read this from the skill when you need " +
			"depth beyond the command tree; read help before a first use of a mutating capability.",
		Params: []Param{
			{Name: "page", Kind: "arg", Type: "string", Required: false, Default: "root",
				Contract: "Wiki page: root (the index), a bare group name (for example status), or a " +
					"capability name (for example status.get)."},
		},
		Outputs: []OutputField{
			{Name: "wiki page", Contract: "One complete navigable page: index, group page or capability contract with navigation.",
				Budget: "Exactly one page per call; documentation is never aggregated or truncated."},
		},
		SideEffects: ReadOnly,
		Invariants: []string{
			"The wiki is generated from the registry: it never becomes a second description of a command.",
			"Documentation is never aggregated: one call, one complete page.",
		},
		Examples: []Example{
			{Command: "videosluice-agent wiki show", Result: "the wiki index with every page mapped"},
			{Command: "videosluice-agent wiki show routing.apply", Result: "the routing.apply page: complete contract plus wiki navigation"},
		},
		SeeAlso: []string{"help.show", "skill.show"},
	},
	Capability{
		Name:    "config.check",
		Summary: "Validate a broker configuration and summarize its normalized product graph.",
		Contract: "Loads the configuration document with the same public loader the broker applies " +
			"at startup and runs the same normalization, so acceptance here means the broker would " +
			"accept it. The aggregate response reports the normalized shape: source and stream " +
			"count, transports, codecs and the runtime settings that govern behavior. Requesting " +
			"--section returns the complete normalized section in detail. A document that fails " +
			"loading or normalization is refused with a machine-readable config_invalid error whose " +
			"message is the loader's exact refusal; a rejected document is never summarized as if " +
			"it were valid. This command reads one file and changes nothing.",
		Params: []Param{
			{Name: "config", Kind: "flag", Type: "string", Required: true,
				Contract: "Absolute path of the broker JSON configuration document."},
			{Name: "section", Kind: "flag", Type: "string", Required: false,
				Contract: "One top-level section of the normalized document: sources, streams or runtime. " +
					"Returns that section complete and normalized in detail; an unknown section is " +
					"refused with the valid list."},
		},
		Outputs: []OutputField{
			{Name: "summary.shape", Contract: "Counts and identity of the normalized graph: sources, streams, transports, codecs.",
				Budget: "Counts and short identifiers only."},
			{Name: "summary.runtime", Contract: "The runtime settings that govern behavior (watchdog, warmup, governor, status socket).",
				Budget: "One line per setting; the full nested structures live in the sections."},
			{Name: "detail", Contract: "The complete normalized section named by --section.",
				Budget: "Absent without --section; complete and normalized otherwise."},
			{Name: "omitted", Contract: "Declared reduction with the section count and the exact continuation command.",
				Budget: "Present whenever sections were not requested."},
		},
		SideEffects: ReadOnly,
		Invariants: []string{
			"Reads exactly one file: no configuration is written, normalized or not.",
			"Acceptance equals the broker's own startup acceptance; this command never relaxes validation.",
		},
		Examples: []Example{
			{Command: "videosluice-agent config check --config /etc/videosluice/broker.json",
				Result: "envelope with the normalized graph shape and the runtime settings"},
			{Command: "videosluice-agent config check --config /etc/videosluice/broker.json --section runtime",
				Result: "the complete normalized runtime section in detail"},
		},
		SeeAlso: []string{"status.get", "capabilities.discover"},
	},
	Capability{
		Name:    "capabilities.discover",
		Summary: "Run the local component discovery and summarize the attested capability inventory.",
		Contract: "Runs the same bounded local component discovery the broker runs at startup and " +
			"returns its inventory: every discovered engine, media API and product worker with its " +
			"availability, state and candidacy evidence. The aggregate lists one digest per " +
			"component (ID, backend, hardware, available, state) and counts; requesting --component " +
			"returns that component's complete record including operations and evidence. Presence " +
			"is candidacy only: a discovered component proves that a stream can be processed only " +
			"together with runtime attestation. Discovery probes the local system without opening " +
			"media devices and is bounded by --probe-timeout.",
		Params: []Param{
			{Name: "engine-directory", Kind: "flag", Type: "string", Required: false,
				Contract: "Absolute path of the product worker/plugin directory to probe, as the broker's " +
					"--engine-directory. Empty probes the platform default locations."},
			{Name: "probe-timeout", Kind: "flag", Type: "duration", Required: false, Default: "8s",
				Contract: "Bounded discovery timeout, matching the broker's default. Refused above 60s."},
			{Name: "component", Kind: "flag", Type: "string", Required: false,
				Contract: "Exact component ID from the inventory. Returns that component's complete " +
					"record in detail; unknown IDs are refused with the valid ID list."},
		},
		Outputs: []OutputField{
			{Name: "summary.components", Contract: "One digest per component: ID, backend, hardware, available, state.",
				Budget: "Digest lines; operations and evidence are in the --component detail."},
			{Name: "summary.counts", Contract: "Component totals by availability and by hardware/software backend class.",
				Budget: "Counts are the aggregate."},
			{Name: "detail", Contract: "The complete record of exactly the requested --component scope.",
				Budget: "Absent without --component; complete otherwise."},
			{Name: "omitted", Contract: "Declared reduction with component count and the exact continuation command.",
				Budget: "Present whenever complete component records were not requested."},
		},
		SideEffects: ReadOnly,
		Invariants: []string{
			"Candidacy is not capability: only runtime attestation proves a processed stream.",
			"No media device is opened and no probe exceeds its timeout.",
		},
		Examples: []Example{
			{Command: "videosluice-agent capabilities discover",
				Result: "envelope with the component digests and availability counts"},
			{Command: "videosluice-agent capabilities discover --component vpu-jpu",
				Result: "the complete record of component vpu-jpu including its operations and evidence"},
		},
		SeeAlso: []string{"config.check", "status.get"},
	},
	Capability{
		Name:    "guard.inspect",
		Summary: "Read the persisted frame cleanup guard exactly as the broker enforces it at startup.",
		Contract: "Loads the frame cleanup guard from a state directory with the same public loader " +
			"the broker applies at startup and returns its machine-visible status: incident " +
			"identity, reason, guard path, guard file SHA-256, incident boot identity and the exact " +
			"remediation command with every guard-derived value filled in. No guard is an active " +
			"ok response with active=false: absence of the latch is a positive fact, not an error. " +
			"An invalid document is refused with guard_invalid and needs operator review, exactly " +
			"like at startup. Use this before starting capture owners after a failure: a guard " +
			"survives service restarts and OS boots, and only the published remediation clears it.",
		Params: []Param{
			{Name: "state-directory", Kind: "flag", Type: "string", Required: true,
				Contract: "Absolute state directory of the source, the same one configured in the broker " +
					"plan; the guard is read at its camera/frame-cleanup-guard.json path."},
		},
		Outputs: []OutputField{
			{Name: "summary.active", Contract: "True when a latch holds capture admission, false when no guard exists.",
				Budget: "Always present."},
			{Name: "summary.guard", Contract: "The complete guard status: incident_id, reason, guard_path, guard_sha256, boot_id, created_at, remediation.",
				Budget: "The document is small and actionable: it is carried complete whenever active."},
			{Name: "error", Contract: "guard_invalid when the document is unreadable or malformed: operator review is required.",
				Budget: "Never summarized as a healthy state."},
		},
		SideEffects: ReadOnly,
		Invariants: []string{
			"Never deletes, moves or edits a guard: only the published remediation clears a latch.",
			"The loader is the broker's own: acceptance here equals startup enforcement.",
		},
		Examples: []Example{
			{Command: "videosluice-agent guard inspect --state-directory /var/lib/videosluice/front",
				Result: "envelope with active=false when no latch exists, or the complete guard and its remediation"},
		},
		SeeAlso: []string{"status.get", "install.inspect"},
	},
	Capability{
		Name:    "install.inspect",
		Summary: "Inspect the installed immutable release of a PAL home, optionally verifying its payload.",
		Contract: "Reads the installed release of a PAL home through the installer's documented " +
			"layout: the current pointer and the release manifest (schema videosluice.release.v1) " +
			"with version, source commit, OS, architecture, variant and the complete payload file " +
			"hashes. The aggregate reports the release identity and payload counts; --files " +
			"returns the complete file manifest in detail; --verify recomputes every payload hash " +
			"and reports only mismatches against the manifest, with exact counts and the exact " +
			"continuation command when the mismatch list itself is reduced. An empty or inconsistent " +
			"home is an error, never an empty success. This command reads only.",
		Params: []Param{
			{Name: "home", Kind: "flag", Type: "string", Required: false,
				Contract: "PAL home directory to inspect. Defaults to the installer's documented home: " +
					"$VIDEOSLUICE_HOME, else $XDG_DATA_HOME/videosluice, else ~/.local/share/videosluice."},
			{Name: "files", Kind: "flag", Type: "bool", Required: false,
				Contract: "Return the complete payload file manifest (path and SHA-256) in detail."},
			{Name: "verify", Kind: "flag", Type: "bool", Required: false,
				Contract: "Recompute every payload hash and compare with the manifest. Reports verified " +
					"and mismatched counts plus each mismatch; a large mismatch list is reduced with " +
					"the exact continuation command."},
		},
		Outputs: []OutputField{
			{Name: "summary.release", Contract: "Release identity: version, source_commit, os, arch, variant, file count.",
				Budget: "Scalars only."},
			{Name: "summary.install", Contract: "Home layout facts: home path, current release pointer, payload size.",
				Budget: "One line each."},
			{Name: "summary.verification", Contract: "With --verify: verified and mismatched counts.",
				Budget: "Counts are the aggregate; mismatches are listed below."},
			{Name: "detail", Contract: "The complete payload file manifest when --files is requested.",
				Budget: "Absent otherwise; complete otherwise."},
			{Name: "omitted", Contract: "Declared reduction with total, shown, exact identifiers and the continuation command.",
				Budget: "Present whenever a list (file manifest, mismatches) is reduced."},
		},
		SideEffects: ReadOnly,
		Invariants: []string{
			"Never installs, upgrades, deletes or activates anything: inspection only.",
			"Hash verification compares against the immutable manifest; it never repairs or rewrites.",
		},
		Examples: []Example{
			{Command: "videosluice-agent install inspect --home ~/.local/share/videosluice",
				Result: "envelope with the installed release identity and payload counts"},
			{Command: "videosluice-agent install inspect --home ~/.local/share/videosluice --verify",
				Result: "verification counts and any payload mismatches against the manifest"},
		},
		SeeAlso: []string{"guard.inspect", "config.check"},
	},
	Capability{
		Name:    "routing.preview",
		Summary: "Preview a routing change transactionally without touching the plan.",
		Contract: "Issues the preview action of video-broker.routing-control.v2: the routing store " +
			"performs the same catalog, revision and graph validation an apply would perform and " +
			"then releases its lock without changing the plan. The aggregate reports what would " +
			"change: current and candidate revision, the exact expected_revision the later apply " +
			"must present (apply_expected_revision), and the exact changed source and stream IDs. " +
			"detail carries the complete preview with the per-change records. Preview is not a " +
			"reservation: a later apply can still conflict and must be re-decided from a fresh " +
			"routing.read. The request is refused unless expected_revision matches the plan the " +
			"change replaces and at least one selection is present.",
		Params: []Param{
			{Name: "routing-control-socket", Kind: "flag", Type: "string", Required: true,
				Contract: "Absolute path of the standalone routing control socket."},
			{Name: "expected-revision", Kind: "flag", Type: "int", Required: true,
				Contract: "Plan revision the change replaces, as returned by routing.read or by a " +
					"previous preview (apply_expected_revision). Compare-and-swap: the store refuses " +
					"any other revision and nothing changes."},
			{Name: "selection", Kind: "flag", Type: "string", Required: true, Repeatable: true,
				Contract: "Stream selection as stream=option, repeatable; the option ID comes from " +
					"the catalog (routing.read --stream). At least one selection is required."},
			{Name: "source-selection", Kind: "flag", Type: "string", Required: false, Repeatable: true,
				Contract: "Source mode selection as source=mode, repeatable; the mode ID comes from the " +
					"catalog source modes."},
		},
		Outputs: []OutputField{
			{Name: "summary.current_revision", Contract: "Plan revision the store validated against.",
				Budget: "Scalar."},
			{Name: "summary.candidate_revision", Contract: "Plan revision the change would create.",
				Budget: "Scalar."},
			{Name: "summary.apply_expected_revision", Contract: "The exact expected_revision a later routing.apply must present.",
				Budget: "Scalar; chain preview to apply without a re-read."},
			{Name: "summary.changed_source_ids", Contract: "Exact source IDs whose mode would change.",
				Budget: "ID list; the change records are in detail."},
			{Name: "summary.changed_stream_ids", Contract: "Exact stream IDs whose selection would change.",
				Budget: "ID list; the change records are in detail."},
			{Name: "detail", Contract: "The complete preview record including every per-change record and the candidate plan.",
				Budget: "Complete for the previewed scope; the change maps are bounded by the selections themselves."},
			{Name: "omitted", Contract: "Declared reduction when the response carries catalog, plan or runtime aggregates.",
				Budget: "Continue points to routing.read for those."},
		},
		SideEffects: ReadOnly,
		Invariants: []string{
			"Preview is not a reservation: it holds no lock and guarantees nothing about a later apply.",
			"Catalog IDs are opaque: never infer device paths, codecs or hardware policy from them.",
		},
		Examples: []Example{
			{Command: "videosluice-agent routing preview --routing-control-socket /run/videosluice/routing.sock --expected-revision 3 --selection live=live-balanced",
				Result: "envelope with the changed IDs and apply_expected_revision for the follow-up apply"},
		},
		SeeAlso: []string{"routing.apply", "routing.read"},
	},
	Capability{
		Name:    "routing.apply",
		Summary: "Apply routing selections transactionally under compare-and-swap revision control.",
		Contract: "Issues the apply action of video-broker.routing-control.v2: one routing " +
			"transaction owned by the routing store rebinds the selected streams and sources and " +
			"persists the resulting plan. The request is refused unless expected_revision matches " +
			"the plan the change replaces: on a revision conflict nothing changes — re-read " +
			"routing.read and decide again, never retry blindly with a stale revision. The store " +
			"assigns the operation_id and returns the operation snapshot; use routing.progress with " +
			"that ID to follow an asynchronous apply to its terminal state. The aggregate reports " +
			"the operation state and the resulting plan revision and selections; detail carries the " +
			"complete operation snapshot. A refused apply is always an error envelope with the " +
			"store's exact code and phase.",
		Params: []Param{
			{Name: "routing-control-socket", Kind: "flag", Type: "string", Required: true,
				Contract: "Absolute path of the standalone routing control socket."},
			{Name: "expected-revision", Kind: "flag", Type: "int", Required: true,
				Contract: "Plan revision the change replaces (routing.read plan revision, or the " +
					"apply_expected_revision of a preview). Compare-and-swap: mandatory, never zero."},
			{Name: "selection", Kind: "flag", Type: "string", Required: true, Repeatable: true,
				Contract: "Stream selection as stream=option, repeatable; at least one is required."},
			{Name: "source-selection", Kind: "flag", Type: "string", Required: false, Repeatable: true,
				Contract: "Source mode selection as source=mode, repeatable."},
		},
		Outputs: []OutputField{
			{Name: "summary.operation", Contract: "Operation identity and state: id, action, state, phase, expected_revision, started_at, finished_at.",
				Budget: "Scalars; the complete snapshot is in detail."},
			{Name: "summary.plan", Contract: "Resulting plan revision and the effective selection per stream when the operation completed.",
				Budget: "Small map bounded by the stream count."},
			{Name: "detail", Contract: "The complete operation snapshot including its error when it failed.",
				Budget: "Complete and immutable."},
			{Name: "omitted", Contract: "Declared reduction when the response carries catalog, plan or runtime aggregates.",
				Budget: "Continue points to routing.read for those."},
		},
		SideEffects: Mutating,
		Invariants: []string{
			"Expected-revision is mandatory: the store refuses a zero or stale revision and nothing changes.",
			"The store assigns operation IDs; an apply never takes one from the caller.",
			"On revision conflict: re-read, re-decide. Blind retries with a stale revision are forbidden.",
			"The transaction is owned by the routing store; selections are persisted with their rollback state.",
		},
		Examples: []Example{
			{Command: "videosluice-agent routing apply --routing-control-socket /run/videosluice/routing.sock --expected-revision 3 --selection live=live-balanced",
				Result: "envelope with the operation state and the resulting plan revision"},
		},
		SeeAlso: []string{"routing.preview", "routing.rollback", "routing.progress"},
	},
	Capability{
		Name:    "routing.rollback",
		Summary: "Roll back the last persisted routing change transactionally under CAS.",
		Contract: "Issues the rollback action of video-broker.routing-control.v2: one transaction " +
			"owned by the routing store restores the plan's persisted rollback selections. The " +
			"request carries no selections and is refused unless expected_revision matches the " +
			"plan being rolled back; on conflict nothing changes and the agent must re-read and " +
			"decide again. The store assigns the operation_id and returns the operation snapshot; " +
			"routing.progress follows it. The aggregate reports the operation state and resulting " +
			"plan; detail carries the complete snapshot.",
		Params: []Param{
			{Name: "routing-control-socket", Kind: "flag", Type: "string", Required: true,
				Contract: "Absolute path of the standalone routing control socket."},
			{Name: "expected-revision", Kind: "flag", Type: "int", Required: true,
				Contract: "Plan revision being rolled back (routing.read plan revision). Compare-and-swap: mandatory."},
		},
		Outputs: []OutputField{
			{Name: "summary.operation", Contract: "Operation identity and state: id, action, state, phase, expected_revision, started_at, finished_at.",
				Budget: "Scalars; the complete snapshot is in detail."},
			{Name: "summary.plan", Contract: "Resulting plan revision and the restored selection per stream when the operation completed.",
				Budget: "Small map bounded by the stream count."},
			{Name: "detail", Contract: "The complete operation snapshot including its error when it failed.",
				Budget: "Complete and immutable."},
			{Name: "omitted", Contract: "Declared reduction when the response carries catalog, plan or runtime aggregates.",
				Budget: "Continue points to routing.read for those."},
		},
		SideEffects: Mutating,
		Invariants: []string{
			"Expected-revision is mandatory: the store refuses a zero or stale revision and nothing changes.",
			"Rollback carries no selections: it restores the persisted rollback state, never an invented target.",
			"On revision conflict: re-read, re-decide. Blind retries with a stale revision are forbidden.",
		},
		Examples: []Example{
			{Command: "videosluice-agent routing rollback --routing-control-socket /run/videosluice/routing.sock --expected-revision 4",
				Result: "envelope with the rollback operation state and the restored plan"},
		},
		SeeAlso: []string{"routing.apply", "routing.progress"},
	},
	Capability{
		Name:    "routing.progress",
		Summary: "Read one snapshot of a routing operation's progress.",
		Contract: "Issues the progress action of video-broker.routing-control.v2 for exactly one " +
			"operation ID and returns its immutable snapshot: state, phase, expected revision, " +
			"start and finish times, resulting plan when completed and the exact error when it " +
			"failed. Progress is one observation instant: an operation in a non-terminal state " +
			"converges on its own and needs no repeated commands; poll again only while a decision " +
			"depends on the outcome. An unknown or malformed operation ID is refused by the store " +
			"and reported as a machine-readable error.",
		Params: []Param{
			{Name: "routing-control-socket", Kind: "flag", Type: "string", Required: true,
				Contract: "Absolute path of the standalone routing control socket."},
			{Name: "operation-id", Kind: "flag", Type: "string", Required: true,
				Contract: "Exact operation ID returned by routing.apply or routing.rollback."},
		},
		Outputs: []OutputField{
			{Name: "summary.operation", Contract: "Operation identity and state: id, action, state, phase, expected_revision, started_at, finished_at.",
				Budget: "Scalars; the complete snapshot is in detail."},
			{Name: "summary.plan", Contract: "Resulting plan revision and selections when the operation completed.",
				Budget: "Small map bounded by the stream count."},
			{Name: "detail", Contract: "The complete operation snapshot including its error when it failed.",
				Budget: "Complete and immutable."},
			{Name: "omitted", Contract: "Declared reduction when the response carries catalog, plan or runtime aggregates.",
				Budget: "Continue points to routing.read for those."},
		},
		SideEffects: ReadOnly,
		Invariants: []string{
			"Progress observes; it never advances, retries or cancels an operation.",
			"Terminal states are final: a finished operation keeps its snapshot immutable.",
		},
		Examples: []Example{
			{Command: "videosluice-agent routing progress --routing-control-socket /run/videosluice/routing.sock --operation-id 20261212T170000Z-7f3a",
				Result: "envelope with the operation state and, when finished, the resulting plan"},
		},
		SeeAlso: []string{"routing.apply", "routing.read"},
	},
)

func mustRegistry(capabilities ...Capability) *Registry {
	registry, err := NewRegistry(capabilities...)
	if err != nil {
		panic(err)
	}
	return registry
}
