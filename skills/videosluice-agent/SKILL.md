# VideoSluice — agent skill

VideoSluice is an independent video capture, processing and multi-consumer
fan-out product: one capture owner, controlled outputs to live delivery,
archive and frame analysis. This skill teaches an AI agent to orient itself
inside the system and govern it through the agentic control surface
(`videosluice-agent`), which ships inside the same release asset as this
file.

## Orientation in three reads

Optional depth: `videosluice-agent wiki show` renders the navigable wiki of
the surface — the index maps every page; `wiki show <group>` lists a group and
`wiki show <group>.<verb>` is that command's page with its cross-links. One
call returns exactly one page; the wiki is generated from the command
registry, so it never disagrees with the help.

1. `videosluice-agent help` — the command tree and the output contract.
2. `videosluice-agent help <group> <verb>` — the full contract of the one
   command you are about to use: every parameter, every output field, side
   effects, invariants, budget behavior and examples.
3. `videosluice-agent status get --status-socket <path>` — the live state of
   the system in one bounded read.

Help is authoritative: it is generated from the capability registry that
defines the surface. Never rely on remembered flags after an upgrade; re-read
the capability help.

## The output contract (context budget)

Every command returns one JSON envelope (`videosluice.agentic.envelope.v1`):

- `summary` — bounded and aggregated; always safe for your context.
- `detail` — the complete data of exactly the scope you requested.
- `omitted` — present whenever the response carries less than the complete
  state: it names the exact counts, the exact identifiers and the **exact
  command** that retrieves the remainder. Silent truncation is a protocol
  violation and never happens.
- `error` — machine-readable failure with code and message.

Discipline: prefer the aggregate; drill down with the documented `continue`
command or the `--source`/`--stream` scopes only when a decision needs the
detail; never guess missing data — if it is not in the envelope, it is listed
in `omitted` or absent from the product state.

## MCP mode

`videosluice-agent mcp serve` speaks the Model Context Protocol on stdio:
every capability is one MCP tool (same implementations, same envelope), the
skill is the resource `videosluice://skill`, and `tools/list` is paginated so
the surface never floods your context in one listing. Tool descriptions
carry the contract and defer the exhaustive output and budget reference to
the `help.show` tool.

## Operating discipline

- **Observe first, then act.** `status.get` for graph health and any frame
  cleanup guard; `routing.read` for catalog, selections and live runtime.
- **Opaque IDs stay opaque.** Catalog source/stream/option IDs deliberately
  hide device paths, codecs and hardware policy. Never infer hardware
  capability from an ID or a board name; only declared capability evidence
  counts.
- **Mutations follow their owner contract.** Routing mutations (when exposed)
  require `expected_revision` CAS and go through the same transactional
  control socket operators use; never edit broker state files directly.
- **A frame cleanup guard is a safety latch.** While `status.get` reports one,
  capture admission is held and no restart clears it: follow the exact
  `remediation` command it publishes (physical power cycle plus the
  administrative recovery tool). Never delete guard files by hand.
- **Do not invent fallbacks.** The product never substitutes software
  fallback or reduced cadence for missing hardware; report what the envelope
  actually says.

## Where the rest lives

- `<asset root>/PROTOCOL.md` — the wire and status contracts the surface
  reads (status socket, routing control, frame protocol).
- `<asset root>/docs/ARCHITECTURE.md`, `docs/GOVERNANCE.md`,
  `docs/VERIFICATION.md` — boundaries, change policy and proof rules.
- `<asset root>/tools/README.md` — the administrative recovery contract.
- This file: `<asset root>/skills/videosluice-agent/SKILL.md`; the tool also
  prints it with `videosluice-agent skill`.

The surface grows through one registry (`agentwire`, schema
`videosluice.agentic.v1`); `videosluice-agent help` always lists the current
complete command tree.
