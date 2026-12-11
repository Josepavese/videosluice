# Frame cleanup guard observability and recovery contract

A frame source whose retirement cannot prove the hardware release latches a
persistent `frame-cleanup-guard.json` that holds capture admission across
service restarts, OS boots and mode changes. The latch is a safety property:
the next generation must never claim an unverified release. But a startup
cleanup failure turned one unproven release into an indefinite no-capture
state with no machine-visible contract: the health snapshot named only a
generic process condition, the admission error named neither the guard nor
its recovery, and the only exit was an operator-derived invocation of the
administrative recovery tool after a physical power cycle.

The status contract now exposes the latch. While a guard is active the source
entry carries a `frame_cleanup_guard` object — incident identity, reason,
guard path, guard file SHA-256, incident boot identity and the exact
remediation command with every guard-derived value — and the source state is
`degraded` with the same actionable condition as `last_error`. The embedding
supervisor reads the remediation from status instead of re-deriving guard
values by hand, fails fast on the condition instead of retrying capture, and
follows the exact integration sequence documented around the existing
recovery entry point in `tools/README.md`. The guard document schema stays
`video-broker.frame-cleanup-guard.v1`, so existing incident archives and the
recovery tool remain valid; the published hash is over the exact guard file
bytes a recovery request must present.

A retirement that completes without proving the release is now retried within
a bounded budget before the guard is latched: a later success of the same
operation is the release receipt and must not hold admission, while a
persistent failure keeps the terminal latch. A timed-out retirement is never
retried in place; it remains the pending original operation whose later
confirmation already clears a `cleanup_pending` guard. The startup cleanup now
owns every prepared generation that never transfers ownership — including one
whose admission failed, which previously retired without any latch — and the
startup, child-exit and reconcile retirements share this single bounded path.
The guard file format, admission semantics and the recovery tool checks are
unchanged.

Regression covers the startup cleanup failure creating and publishing the
guard (previously only hand-seeded guards were tested), the bounded retry
proving a transient release without latching, the timed-out retirement
staying pending, the failed-admission generation reaching the same latch, and
the status wire shape. The Go broker suites and the
recovery tool tests pass; the exact integration flow — supervisor fail-fast,
quiescence, physical power cycle and archived recovery on RDK X5 — remains
embedding-application and hardware qualification. Removing the latch,
auto-clearing on restart, and an in-process recovery action owned by the
broker were rejected: the broker owns only bounded source recovery, while
hardware reset, service supervision and deployment transactions belong to the
embedding platform.
