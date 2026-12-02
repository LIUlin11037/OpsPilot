"""Execute the fixed historical scope and checkpoint every observation."""

from collections.abc import Callable
from dataclasses import dataclass
from time import monotonic
from typing import TypedDict

from langgraph.graph import END, START, StateGraph

from opspilot.core.diagnosis import (
    DiagnosisReport, Evidence, ToolName, measure_tool_call, suggest_next_checks, tool_call_from_evidence,
)
from opspilot.core.gateway_diagnosis import add_gateway_failure_evidence
from opspilot.core.gateway_evidence import GatewayMarkerRule
from opspilot.core.incident_report import summarize_incident
from opspilot.core.incident_next_checks import suggest_incident_checks
from opspilot.core.incident_traces import IncidentTraceTool, attach_incident_traces
from opspilot.core.incident_window import IncidentWindow
from opspilot.core.investigation import IncidentJournal


@dataclass(frozen=True)
class WindowRead:
    tool: ToolName
    source: str
    read: Callable[[float], Evidence]
    unavailable: Callable[[str], Evidence]
    timeout_seconds: float
    gateway_markers: dict[str, GatewayMarkerRule] | None = None


class _State(TypedDict, total=False):
    report: DiagnosisReport


def run_incident_diagnosis(
    question: str, window: IncidentWindow, service: str, reads: tuple[WindowRead, ...],
    metric_budget_seconds: float, trace_tool: IncidentTraceTool | None, journal: IncidentJournal,
) -> DiagnosisReport:
    def collect(_state: _State) -> _State:
        metric_deadline = None
        metrics_exhausted = any(
            item["tool"] == "inspect_service_metrics" and item.get("reason") == "time_budget_exhausted"
            for item in journal.checkpoint["evidence"]
        )
        for index in range(len(journal.checkpoint["evidence"]), len(reads)):
            tool = reads[index]
            timeout = tool.timeout_seconds
            reason = None
            if tool.tool == "inspect_service_metrics" and metrics_exhausted:
                reason = "time_budget_exhausted"
            elif tool.tool == "inspect_service_metrics":
                if metric_deadline is None:
                    metric_deadline = (
                        monotonic() + metric_budget_seconds - journal.spent_ms("inspect_service_metrics") / 1000
                    )
                timeout = min(timeout, metric_deadline - monotonic())
                if timeout <= 0:
                    reason = "time_budget_exhausted"
            if reason is None and not journal.begin_incident_read(index, tool.tool, tool.source, timeout * 1000):
                reason = "interruption_retry_exhausted"
            if reason is None and tool.tool == "inspect_service_metrics" and metric_deadline is not None:
                timeout = min(timeout, metric_deadline - monotonic())
                if timeout <= 0:
                    reason = "time_budget_exhausted"
            if reason is not None:
                evidence, elapsed = tool.unavailable(reason), 0.0
            else:
                evidence, elapsed = measure_tool_call(lambda: tool.read(timeout))
            checkpoint = journal.checkpoint
            journal.finish_incident_read({
                **checkpoint, "evidence": [*checkpoint["evidence"], evidence],
                "tool_calls": [*checkpoint["tool_calls"], tool_call_from_evidence(evidence, elapsed)],
                "elapsed_ms": checkpoint["elapsed_ms"] + elapsed,
            }, evidence, elapsed)

        checkpoint = journal.checkpoint
        historical = checkpoint["evidence"][:len(reads)]
        report: DiagnosisReport = {
            "question": question, "status": "no_failure_observed" if historical[0]["health"] == "healthy" else "undetermined",
            "conclusion": "", "processing_correlation": None, "evidence": historical,
            "tool_calls": checkpoint["tool_calls"][:len(reads)], "next_checks": suggest_next_checks(historical),
        }
        return {"report": summarize_incident(report, window, service)}

    graph = StateGraph(_State)
    graph.add_node("collect_window", collect)
    graph.add_edge(START, "collect_window")
    if trace_tool is None:
        graph.add_edge("collect_window", END)
    else:
        graph.add_node("follow_traces", lambda state: {"report": attach_incident_traces(
            state["report"], trace_tool.read, journal=journal, trace_tool=trace_tool,
        )})
        graph.add_edge("collect_window", "follow_traces")
        graph.add_edge("follow_traces", END)
    report = graph.compile().invoke({})["report"]
    gateway_markers = next((read.gateway_markers for read in reads if read.gateway_markers is not None), None)
    if gateway_markers is not None:
        add_gateway_failure_evidence(report, gateway_markers)
    report["next_checks"] = suggest_incident_checks(report)
    return report
