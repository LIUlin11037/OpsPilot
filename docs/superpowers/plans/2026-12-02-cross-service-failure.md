# Cross-Service Failure Evidence Implementation Plan

**Goal:** Show evidence-backed failures at service boundaries in single-request and historical reports.

**Architecture:** Reuse the normalized request spans to describe direct client-to-server links. Carry an optional bounded summary through existing saved reports, offset each reference when embedded in an incident, and validate optional references during comparison.

**Tech stack:** Python 3.10+, LangGraph, Jaeger query API, SQLite, pytest.

**Spec:** [v2.8 cross-service design](../specs/2026-12-02-cross-service-failure-design.md)

- [ ] Add failing tests for exact pairs, caller-side evidence, missing or ambiguous receivers, missing telemetry, unrelated IDs and parallel failures. Implement shared analysis, wire report references through both workflows and verify comparison references. Run startup and pytest before committing.
- [ ] Add failing tests for both Markdown entry points. Render statuses, per-task evidence indexes and read-only investigation directions. Run startup and pytest before committing.
- [ ] Replay the v1.6 and Envoy archives through the existing CLI, check readback, compatibility and missing receiver evidence, and document the results. Run startup and pytest before committing.
