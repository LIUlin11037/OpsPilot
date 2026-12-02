# Unified Incident Review Implementation Plan

> **For agentic workers:** Use superpowers:executing-plans for the implementation. Steps use checkboxes for tracking.

**Goal:** Read a historical diagnosis and its verified downstream log checks with one task ID offline.

**Architecture:** Find explicitly linked reports in the existing SQLite store. Revalidate the saved scope against the original incident and expose a typed view without writing to the store. Render the explicit view through the existing report command.

**Tech Stack:** Python 3.10+, SQLite, pytest.

**Spec:** [Unified incident review](../specs/2026-12-02-unified-incident-review-design.md)

## Constraints

Keep default report output compatible, evidence numbers local to their tasks, and original diagnoses intact. Reuse the ZIP format and explicitly selected task IDs. The new entry point is offline and read-only. Run `python -m opspilot` and `python -m pytest` before committing.

## Tasks

- [x] Add regressions for foreign reports, bool indexes, changed service and Trace ID, one-nanosecond window drift, wrong result and invalid saved records. Implement `build_incident_review` in `src/opspilot/incident_review.py` and store lookup in `src/opspilot/task_store.py`. Reuse `resolve_downstream_log_scope` and verify deterministic order and the legacy empty view. Commit the validated report lookup and view.
- [x] In CLI tests, verify legacy output byte-for-byte, explicit JSON and Markdown, and the non-historical usage error. Add `report --include-downstream-logs` in `src/opspilot/__main__.py` and `render_incident_review_markdown` in `src/opspilot/report_markdown.py`. Keep the original report at the start of Markdown and show independent supplement IDs. Commit the CLI and rendering.
- [x] Replay the v2.9 archived incident and five checks, confirm selected ZIP round-trip equivalence, and verify invalid references on a separate local copy. Preserve the source database and use a network-denying CLI during replay. Document the command, result interpretation and repro steps. Commit the offline acceptance and documentation.
