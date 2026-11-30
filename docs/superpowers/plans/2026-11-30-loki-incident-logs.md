# OpsPilot v2.1 Loki Implementation Plan

> **For agentic workers:** Use superpowers:executing-plans or superpowers:subagent-driven-development to implement the tasks in order.

**Goal:** Use a Loki log source in existing historical investigations and verify it with an isolated Loki and Jaeger run.

**Architecture:** A read-only connector emits the existing service-log evidence with optional Loki scope and provenance fields. CLI assembly chooses one log connector and freezes the source with the v2.0 task; diagnosis and comparison inspect the saved evidence.

**Tech stack:** Python 3.10+, standard-library HTTP, LangGraph, SQLite, pytest.

**Spec:** [Loki incident logs design](../specs/2026-11-30-loki-incident-logs-design.md)

## Constraints

- Default pytest runs offline. Historical request scope stays immutable and credentials come from the current environment. Trace follow-up keeps the existing 3-attempt and 10-second limits.
- Loki GET uses one exact label, a closed incident window and defaults of 5 seconds and 500 saved entries. The configured ceiling is 10 seconds; a single response is capped at 1 MiB.
- Run `python -m opspilot` and `python -m pytest` before each local commit.

## 1. Read-only connector

- [ ] Add `tests/test_loki.py` using a local HTTP responder. Assert the single bounded GET, closed nanosecond window, tenant/auth behavior, usable rows retained from partial responses, accurate counts and exact timestamp ordering, clean zero, timeouts, body limits and refusal to follow redirects. Verify it fails before implementation.
- [ ] Add `loki_config.py::parse_loki_config(value)` and `connectors/loki.py::LokiConnector.inspect_window(window, service, *, include_trace_candidates=False)`. Use shared HTTP deadline helpers with Jaeger. Store row provenance as `loki_row` and `timestamp_unix_nano` alongside the existing trace ID and timestamp fields. Expose source metadata and counters as optional service-log evidence fields.
- [ ] Run Loki and Jaeger tests, start the application, run the full suite, and commit the validated connector and approved design.

## 2. Historical investigation and offline reports

- [ ] Extend CLI tests to execute and resume using the same task after the Loki read is persisted, to recheck with a new task ID after editing the original config, and to verify previews are offline. Test Markdown candidate rendering and incomplete/differently configured comparisons. Verify the new cases fail first.
- [ ] Add `TargetConfig.loki` and an optional Loki section to saved `IncidentRequest`. Keep the existing JSONL request shape intact. Add the source and query limits to the existing preview. Make the historical runner accept a log `WindowRead` assembled by the CLI, with metadata in both successful and missed observations.
- [ ] Preserve positive anomaly evidence for incomplete logs. Treat incomplete coverage as unknown in summaries and prevent comparisons from implying full-window counts. Match log source, service, Loki label and configured tenant. Preserve legacy JSONL Markdown and audit references.
- [ ] Start the application, run the full suite, and commit the integration.

## 3. Isolated acceptance and reproduction

- [ ] Add a reproducible local fixture with a fixed official Loki version and the existing Jaeger integration. Seed logs independently from OpsPilot and verify raw responses, empty and error windows, recovery, timeout or unavailable source, truncation and service/window boundaries. Connect at least one stored Loki trace ID to Jaeger.
- [ ] Read and compare saved reports after the sources go offline. Re-run the v2.0 interruption demo and the v1.9 comparison. Record actual task IDs, commands, backend versions and observed limitations in the guide, and link it from the README.
- [ ] Start the application, run the full suite, review the whole branch, and commit acceptance. Push only after authorization.
