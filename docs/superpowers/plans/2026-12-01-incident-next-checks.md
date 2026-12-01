# OpsPilot v2.4 Incident Next Checks Implementation Plan

> **For agentic workers:** Use superpowers:executing-plans or superpowers:subagent-driven-development to implement this plan.

**Goal:** Provide up to three scoped follow-up checks in saved historical incident reports.

**Architecture:** The historical runner finalizes suggestions after collecting window and request evidence. A pure module ranks checks and validates references, while the existing Markdown renderer presents the extra fields. Saved reports and checkpoints retain their existing structure.

**Tech stack:** Python 3.10+, LangGraph, SQLite, pytest.

**Spec:** [Incident next checks design](../specs/2026-12-01-incident-next-checks-design.md)

1. Add failing tests for 503 and 504, recovered windows, source gaps, exact trace matching, invalid indexes, deduplication and the three-check maximum. Add optional scope and expected-observation fields to `NextCheck`, implement incident-specific suggestions, and finalize them through the normal LangGraph entry.
2. Add Markdown details and verify persistence, resume and review of previous reports. Replay the native Envoy observations through a local response server and the standard CLI. Confirm the v2.2 evaluation, JSON readback, reference integrity and comparison. Document the behavior and actual results.
3. Run `python -m opspilot` and `python -m pytest` before each local commit. Push only with separate authorization.
