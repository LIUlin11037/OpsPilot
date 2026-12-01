# OpsPilot v2.3 Envoy Blind Test Implementation Plan

> **For agentic workers:** Use superpowers:executing-plans or superpowers:subagent-driven-development to implement this plan.

**Goal:** Check the existing OpsPilot workflow against controlled, real upstream unavailability and response timeout in the same Envoy example.

**Architecture:** A controller starts a fixed Compose project and records actual requests and telemetry. A diagnosis process receives only a neutral question, a window, and read URLs. A verifier joins its stored report to frozen expectations and compares reports after Compose stops.

**Tech stack:** Python 3.10+, Docker Compose, stock Envoy OpenTelemetry example, Loki, Prometheus, Jaeger, pytest.

**Spec:** [Envoy blind test design](../specs/2026-12-01-envoy-real-incident-blind-test-design.md)

1. Build `examples/envoy-blind-test/` with a pinned upstream source reference, isolated gateway, two backend routes and three telemetry services. Pin evidence mapping and first run readiness. Check that real 200, 503 and 504 requests produce the expected source observations. Document validated image references.
2. Add blind run and scoring commands. Keep the control artifacts out of the diagnosis input. Test invalid references, mismatched trace IDs, incorrect fault results, and distinguishing unavailable sources from valid zero. Freeze each window's expected fields from raw source evidence and use the existing CLI for execution, readback and offline comparison. Repair any verified product regressions.
3. Run the full isolated test, verify recovery and neighbor isolation, preserve task IDs and measurements, and repeat the eight-case v2.2 offline evaluation. Record clean reproduction and evidence limits in a guide. Run `python -m opspilot` and `python -m pytest` before each local commit.
