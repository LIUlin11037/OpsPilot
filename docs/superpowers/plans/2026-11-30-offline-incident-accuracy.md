# OpsPilot v2.2 Offline Incident Accuracy Implementation Plan

> **For agentic workers:** Use superpowers:executing-plans or superpowers:subagent-driven-development to implement the tasks in order.

**Goal:** Reproduce and score eight historical diagnosis cases through the real CLI, using independently labeled evidence.

**Architecture:** The v1.5 runner provides fixture hosting, scoped CLI execution, report readback and field checks. A separate v2.2 entry adds historical Loki and Jaeger fixture inputs and checks evidence references against labels stored outside the diagnostic task.

**Tech stack:** Python 3.10+, localhost HTTP, SQLite, pytest.

**Spec:** [Offline incident accuracy design](../specs/2026-11-30-offline-incident-accuracy-design.md)

## Constraints

- Preserve all six v1.5 cases and the default command. Use one dedicated temporary directory, SQLite database and localhost server per v2.2 case.
- Derive case labels before collecting reports. Score structured claims and referenced evidence. Keep setup, runtime and readback errors separate from diagnosis disagreements.
- Verify `python -m opspilot` and `python -m pytest` before each local commit.

## 1. Verify and score the existing diagnosis workflow

- [ ] In `tests/test_incident_accuracy_example.py` pin the new command's passing eight-case output, rejection of an intentionally wrong key label and separation of execution failures. Exercise false positives, false negatives, incorrect attribution and unsupported clean findings against deliberately altered evidence.
- [ ] Extend `examples/diagnostic-regression/run.py` with exact route validation and local fixture inputs for Loki and Jaeger. Factor out the normal CLI and SQLite readback for reuse. Keep the v1.5 default behavior and output shape.
- [ ] Add `examples/diagnostic-regression/incident_accuracy.py` for structured scoring and `incident-accuracy-cases.json` for the eight cases with provenance and independent labels. Pin reason codes where they distinguish unknown from a proved empty result. Resolve evidence indexes to source identity and exact request identifiers.
- [ ] Run legacy and v2.2 examples, capture coverage and divergences, and fix any confirmed diagnosis regression with its own focused failing test. Start the app and run the full suite before the implementation commit.

## 2. Document the accuracy results and report reading example

- [ ] Record both real CLI evaluation runs, the deliberately incorrect label, scores, provenance and limits in `docs/v2.2-incident-accuracy.md`. Walk through one fault's log, metric and trace references in the same saved report. Link the new guide in the README.
- [ ] Confirm reproducibility from a clean directory, review the changes, and run startup and full tests before committing documentation. Push only with separate authorization.
