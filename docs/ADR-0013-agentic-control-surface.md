# Agentic control surface

An AI agent must be able to orient itself inside VideoSluice and govern every
product function with maximum power. Today the machine-facing surfaces exist
(status socket, routing control socket, one-shot config/capability modes,
admin tools) but each has its own invocation shape, and none of them carries
the exhaustive contract text an agent needs to act safely.

The agentic capability registry in `agentwire/` is the single source of truth
for this surface. Every capability declares once its name, exhaustive
contract, every parameter, every output field, side effects, invariants,
budget behavior and examples. The CLI (`cmd/videosluice-agent`), the future
MCP projection, the shipped skill and any wiki are projections of that one
registry; adding a function means adding one registry entry plus its
implementation, never parallel help texts. `docs/AGENTIC.md` is the
development protocol for those capabilities.

Context budget is part of the contract, not an output option: every command
returns an envelope whose `summary` is bounded and aggregated, and any
reduction is explicit through `omitted` with exact counts and the exact
command that retrieves the rest. Silent truncation is a protocol violation;
full data must always be reachable by drill-down. The skill travels inside
the release and is also compiled into the tool.

Rejected: scraping existing flag help (no contracts, no machine schema);
adopting an external MCP framework (unreviewed dependency and a second
source of tool descriptions); folding the surface into the broker binary
(daemon CLI contract is an existing supervisor interface); generating help
from code comments (comments are not a contract and cannot declare budget
behavior).

Qualification: registry validation proves every capability documents
contract, parameters, outputs and budget; help rendering tests prove each
level is exhaustive; envelope tests prove any reduction is declared; fixture
socket tests prove the commands aggregate real product contracts; the
released asset ships the skill. The full function surface and the MCP
projection extend the same registry and are qualified the same way.
