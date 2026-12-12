# Agentic protocol

VideoSluice is governed by an AI agent through one versioned capability
registry. This document is the protocol for developing agentic capabilities:
a function of the product enters the agentic surface exactly the way
described here, and no parallel description of a command exists anywhere.

## Single source of truth

`agentwire/` (schema `videosluice.agentic.v1`) declares every capability:
name (`<group>.<verb>`), one-line summary, exhaustive contract, every
parameter (kind, type, required, default, contract), every output field with
its budget behavior, side effects, invariants, examples and see-also. The
CLI help (`cmd/videosluice-agent`), the future MCP projection, the shipped
skill and any wiki are rendered from these declarations only. Adding hand
written help or a second description of a command is a protocol violation.

A capability is complete only with all four parts:

1. the registry entry in `agentwire/`;
2. the implementation binding in `cmd/` over the product's **public**
   contracts (status socket, routing control socket, one-shot modes,
   administrative tools) — never internal adapters, never new writers;
3. proofs (below);
4. an update of `skills/videosluice-agent/SKILL.md` when the operating
   discipline an agent must learn changes.

## Output contract and context budget

Every command returns one envelope (`videosluice.agentic.envelope.v1`):
`summary` is bounded and aggregated and always safe for the agent context;
`detail` carries the complete data of exactly the requested scope; `omitted`
declares every reduction with exact counts, the exact identifiers of the
remainder and the exact continuation command; `error` is machine-readable.
Silent truncation is forbidden by construction: `WithOmission` refuses
declarations that do not describe a real reduction or that lack a
continuation command. Documentation (help, skill) is never aggregated: it is
loaded deliberately, one level at a time.

## Help

Help is exhaustive at every level: root (surface map and output contract),
group (all verbs navigable to their full contract), capability (contract,
parameters, outputs with budget behavior, side effects, invariants, examples,
see-also). `videosluice-agent help` is the authoritative contract of each
command; an agent reads it before a first use of a mutating or
administrative capability and after every surface upgrade.

## Projections

The CLI is the reference projection. The MCP projection
(`videosluice-agent mcp serve`) exposes every capability as one MCP tool over
the same registry and the same implementations, with the same envelope
contract in the tool result. Its budget rules are the surface's rules:
`tools/list` is paginated by cursor so the tool listing can never flood a
client's context, tool descriptions carry the contract while deferring the
exhaustive output and budget reference to the `help.show` tool, and the skill
is the resource `videosluice://skill`. The transport's own `mcp` group is
excluded from `tools/list` — it is the serving transport — and that exclusion
is declared in the capability contract, never silent.

## Skill

`skills/videosluice-agent/SKILL.md` is the single copy of the agent skill:
shipped in the release asset at its canonical path and compiled into the
tool (`videosluice-agent skill`). It teaches orientation, budget discipline
and safety invariants, and points to the navigable documentation of the
asset. It describes the current surface only.

## Proofs

For every capability: registry validation (documentation completeness),
help rendering (every level carries contract, parameters, outputs and
budget), envelope rules (every reduction declared or refused), and behavior
tests against fixture sockets exercising the real product contracts,
including the essential refusals. `scripts/check.sh` is the gate; the
released asset ships the tool and the skill together.

## Boundaries

The agentic surface composes public contracts only; PAL/HAL, SSOT,
provider/adapter composition and wire protocols are unchanged
(`docs/GOVERNANCE.md`). Mutating capabilities use the owning contract's
transaction and CAS rules; safety latches (for example the frame cleanup
guard) are surfaced and followed, never bypassed. See
[ADR-0013](ADR-0013-agentic-control-surface.md) for the boundary decision.
