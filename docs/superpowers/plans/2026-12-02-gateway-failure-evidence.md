# Gateway Failure Evidence Implementation Plan

> For agentic workers, execute this plan task by task using the existing linked worktree.

**Goal:** Classify gateway observations during an investigation only when valid scoped log markers support the category.

**Architecture:** Opt-in Loki configuration names two fields and a finite marker mapping. Loki filters and normalizes observations before saving them in the checkpoint. Core classifies normalized events and returns counts and up to three representative samples per category in the report.

**Tech stack:** Python 3.10+, LangGraph, SQLite, pytest.

**Spec:** [v2.5 gateway evidence design](../specs/2026-12-02-gateway-failure-evidence-design.md)

## Constraints and review focus

All target reads stay within the existing Loki query and its limits. The configured status and marker must agree. Malformed fields, out-of-scope rows, disputed request IDs, incomplete reads, and existing reports lacking the optional fields receive explicit coverage.

## Tasks

- [ ] Add connector tests for opt-in mapping, custom fields, limited safe observations, and pre-existing configurations. Validate `loki.gateway_signals` and collect bounded `GatewayLogEvent` records while processing already scoped rows. Show the mapping in the plan and preserve it in the saved request. Verify and commit these changes.
- [ ] Add CLI tests for identical HTTP status with different markers, conflict, exact service and time, incomplete reads, persistence, and recheck. Add Core classification and Markdown presentation. Keep sampled evidence on the historical log entry and avoid exposing all checkpoint observations in finalized reports. Verify and commit these changes.
- [ ] Extend the existing Envoy replay with explicitly opted-in gateway checks. Verify fault, recovery, healthy and missing-source cases and rerun the old replay and v2.2 accuracy cases. Document actual results and commit the acceptance artifacts.

Before each commit run `python -m opspilot` and `python -m pytest`. Keep all commits local pending separate push authorization.
