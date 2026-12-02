# On-Demand Downstream Logs Implementation Plan

**Goal:** Read exact request logs on demand from the confirmed downstream service in a saved report.

**Architecture:** Reuse the Loki range reader and validate returned record scope. Resolve saved cross-service evidence before constructing the plan. Save the supplemental result through the existing local report store.

**Tech stack:** Python 3.10+, Loki HTTP GET, SQLite, pytest.

**Spec:** [v2.9 short design](../specs/2026-12-02-on-demand-downstream-logs-design.md)

- [x] Test and add exact trace filtering, bounded sanitized records and coverage on the Loki reader. Preserve default historical reads. Verify startup and pytest before committing.
- [x] Test and add CLI preview, saved report validation, one read, and JSON and Markdown readback. Reject stale, malformed or foreign evidence before connecting. Verify startup and pytest before committing.
- [x] Replay a confirmed v2.8 call and a gateway-only case against local data. Verify match, empty, partial, timeout and denied outcomes. Document reproduction and verify startup and pytest before committing.
