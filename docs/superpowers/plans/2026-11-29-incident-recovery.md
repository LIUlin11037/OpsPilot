# Historical incident recovery implementation plan

> Execute the tasks inline. Check off verified work and link the final receipts.

Persist each historical incident observation before starting the next read. Reuse the existing task IDs, SQLite locking and report transaction, while keeping the historical scope and trace provenance stable across restarts. [Approved design](../specs/2026-11-29-incident-recovery-design.md)

## Constraints

- Use `6f47fa8` as baseline. Preview performs no reads or writes. History saves by default, tracing remains opt-in, and queue tasks and old reports retain compatibility.
- Budget actual starts conservatively. Jaeger permits three attempted reads and a shared ten seconds per task. Metrics retain the configured shared limit. Successful reads charge measured duration and interrupted ones charge the reserved time. An interrupted logical step may retry once if its stage still has budget.
- Credentials are read from the environment, and the stored scope uses canonical values and resolved paths. Each final report uses the original task ID and preserves the original observation times.
- Run `python -m opspilot` and full `python -m pytest` before each local commit. Push only with separate authorization.

## Task 1. Extend the existing task journal

- [ ] Add storage tests for historical requests, explicit logical read indexes, per-attempt time reservations, saved evidence groups and transactional completion. Run red first.
- [ ] In `investigation_store.py`, add typed incident requests and reuse the same task table and lock. Share start, finish and complete transaction code while keeping the old queue checkpoint shape. Support incident checkpoint trace metadata and reset inherited state for a recheck.
- [ ] Run startup, focused and full tests, then commit storage and design.

## Task 2. Run and recover a historical investigation

- [ ] Add offline regression tests for saved work reuse, timestamps, trace error references, time and attempt limits, ordinary missing results, and budget-exhausted placeholders.
- [ ] Add a journal-backed historical workflow in Core. Reuse current incident and request trace analysis. Persist health, log, each metric and each trace as independently completed steps. Keep already saved lookup summaries and evidence indexes in the final report.
- [ ] Add CLI integration through the existing `diagnose-auto`, `task`, `resume` and `recheck`. Persist parsed configuration, verify plans on resume, and preserve preview, stdout, existing JSON report readers and legacy modes. Exercise the actual CLI from a saved SQLite database.
- [ ] Run startup, focused and full tests. Commit execution and CLI integration.

## Task 3. Prove restart behavior and document the interface

- [ ] Add a local HTTP example that stops a process during the second trace read and then resumes the saved task. Check real request order, original time and evidence, budget-limited third candidate, final SQLite readback, overlapping resumes, stable repeated resume and a new recheck ID. Capture exact IDs and reproduce steps.
- [ ] Repeat the original v0.5 recovery path, v1.5 offline cases and saved v1.9 reports. Review the branch, fix real findings and record the verification. Run startup and full pytest before the final commits.
