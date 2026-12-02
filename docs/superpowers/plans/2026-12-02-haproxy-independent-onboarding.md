# HAProxy Independent Onboarding Implementation Plan

**Goal:** Verify the v2.5 configuration contract with real HAProxy evidence and a fresh Codex onboarding run.

**Architecture:** A scoped Compose project emits native HAProxy access logs from an unchanged target path. The operator captures, checks, and ingests those logs. A separate handoff contains endpoints, settings, and window IDs for standard read-only OpsPilot CLI usage.

**Tech stack:** Python 3.10+, Docker Compose, HAProxy 3.2, Loki, Prometheus.

**Spec:** [v2.6 HAProxy onboarding design](../specs/2026-12-02-haproxy-independent-onboarding-design.md)

- [x] Verify a parser preserves HAProxy timestamps, status and termination state, filters by exact sample ID, and rejects ambiguous capture. Build the Compose fixture and capture healthy, refusal, timeout, application 503, and recovery windows.
- [x] Run the existing CLI against those windows. Check classifications, unknown records and sample locations against native HTTP and Loki response data. Freeze the first-use guide and handoff before independent execution. Run startup and pytest, then commit the experiment and guide.
- [x] Have a fresh Codex use only the handoff and read endpoints. Record elapsed time, task IDs, report comparisons and obstacles. Verify the independent evidence, clean up the isolated project, rerun startup and pytest, and commit the acceptance record.
