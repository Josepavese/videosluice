# Capture release guard recovery

`recover_capture_guard.py` is a standalone administrative tool, not an application
watchdog and not an automatic interpretation of an OS/service restart. It
requires a **physically completed hardware power cycle**, confirmed by the
operator, and a current boot different from the boot of the incident. Every
accelerator and camera owned by that source must have been power-reset. If
this evidence is unavailable, retain the guard and diagnose the platform.

The embedding application must hold its maintenance/update lock, stop the
source owners, verify its installed release, preserve configuration, and
provide the exact guard SHA-256, incident identity, previous boot identity,
service state UID and executable paths of all source owners. The tool checks
quiescence twice, refuses symlinks and unexpectedly writable state, and moves
the exact guard into the required `--recovery-root` with a durable reset receipt.
That archive and its ancestors must be protected and root-owned; select the
administrative PAL, outside the capture state tree. An upgrade can legitimately
reassign runtime state to the service account, but must never transfer ownership
of reset attestations. Existing archives below runtime state remain historical
evidence: this tool does not delete, trust or silently migrate them.
It never changes a release, configuration, hardware control or service.
It is idempotent for the same incident/reset and refuses stale requests.
An interrupted receipt write/archival leaves either the guard or its archived
incident; restart the same request only after rechecking maintenance ownership.

## Embedding integration contract

The broker exposes the active latch machine-visibly before any recovery: the
status socket source entry carries `frame_cleanup_guard` with the incident
identity, reason, guard path, guard SHA-256, incident boot identity and the
exact `remediation` invocation of this tool with every guard-derived value
already filled in. The embedding supervisor reads those values from status
and passes them through; nobody re-derives the guard SHA or the previous boot
identity by hand. While the guard is present the source state is `degraded`
and admission cannot succeed, so the supervisor must fail fast and report the
condition instead of retrying capture: no restart clears the latch.

Recovery is a supervisor-owned transaction, in this order: hold the
maintenance/update lock; record the guard identity from status; stop every
capture owner and verify quiescence (the tool checks it twice and refuses a
running owner); confirm a physical hardware power cycle into a different boot
— mandatory for `provider_release_unconfirmed`, and required whenever a
`cleanup_pending` guard has not confirmed in time; run the exact `remediation`
command filling only the integration-owned arguments (`--recovery-root` an
independent root-owned administrative archive outside the capture state tree,
`--state-owner-uid`, one `--owner-executable` per source owner); then start
the source owners again and verify fresh capture, analysis and archive
progress before declaring recovery complete.

The broker retries one retirement within a bounded budget before latching, so
an existing guard means the release stayed unproven after that budget or after
the pending confirmation window. This contract is additive to the
`video-broker.status.v5` source entry; the guard document schema
`video-broker.frame-cleanup-guard.v1` is unchanged and older incident archives
remain readable.

After successful recovery, the integration may start its source owners and
must verify fresh capture, analysis and archive progress. A service being
active is not recording proof. This recovery does not qualify an untested
software candidate or automatically authorize deployment to another device.

New guards record the kernel boot identity. A guard written before that
metadata existed requires the previous boot identity from retained incident
evidence, explicitly supplied by the administrator; absence is never treated
as an automatic release receipt. Existing incident data is archived, not lost.

Regression command:

```sh
python3 -B -m unittest discover -s tools -p 'test_recover_capture_guard.py'
```
