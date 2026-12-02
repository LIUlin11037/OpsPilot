# Gateway Failure Comparison Implementation Plan

**Goal:** Show each saved incident window's gateway fault evidence in the existing offline comparison.

**Architecture:** The comparison service validates each gateway summary against its own log observation and exposes it as optional per-task data. Markdown renders the two saved views with explicit coverage and sample citations.

**Tech stack:** Python 3.10+, SQLite, pytest.

**Spec:** [v2.7 gateway comparison design](../specs/2026-12-02-gateway-failure-comparison-design.md)

- [ ] Add failing tests for mixed and legacy reports, saved coverage, independent evidence indexes, and invalid log references and sample scope. Extend `compare_incident_reports` and verify before committing the JSON capability.
- [ ] Add failing tests for the Markdown coverage and samples. Reuse labels from the single-report renderer, add the side-by-side view and verify that older comparisons retain their original rendering. Commit the display changes.
- [ ] Use the HAProxy and Envoy SQLite archives through the real CLI. Check saved evidence, JSON and Markdown, previous report compatibility and ZIP handoff in a new database. Record the actual results and commit the acceptance materials.

Run application startup and default pytest before each local commit.
