"""
transform.py
------------
LangGraph stateful transformation pipeline with three nodes:

  Node 1 – InputGuardrail  : PII / injection safety check
  Node 2 – ExtractorAgent  : parse raw text → LogRecord (Pydantic)
  Node 3 – OutputGuardrail : engineering-bounds + ISO-timestamp validation
                             (powered by Instructor)

Self-healing edge: OutputGuardrail → ExtractorAgent (max 3 retries).
Dead-letter queue  : records that exhaust retries are written to
                     `dead_letter_queue` in the final state.
"""

from __future__ import annotations

import json
import logging
import os
import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional, Tuple

import instructor
from langgraph.graph import END, StateGraph
from openai import OpenAI
from pydantic import BaseModel, Field, field_validator, model_validator

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Pydantic schema for a validated log record
# ---------------------------------------------------------------------------

ENGINEERING_BOUNDS: Dict[str, Tuple[float, float]] = {
    "temperature_celsius": (-50.0, 1_500.0),
    "pressure_bar":        (0.0,   500.0),
    "vibration_mm_s":      (0.0,   100.0),
    "flow_rate_l_min":     (0.0,   10_000.0),
    "humidity_pct":        (0.0,   100.0),
    "torque_nm":           (0.0,   5_000.0),
    "rpm":                 (0.0,   100_000.0),
    "power_kw":            (0.0,   10_000.0),
}

DEFAULT_BOUNDS: Tuple[float, float] = (-1e9, 1e9)


class LogRecord(BaseModel):
    """Canonical schema for a single sensor log entry."""

    timestamp:   str   = Field(..., description="ISO-8601 UTC timestamp")
    metric_name: str   = Field(..., description="snake_case sensor metric name")
    value:       float = Field(..., description="Numeric sensor reading")
    status:      Literal["OK", "WARNING", "CRITICAL", "ERROR"] = Field(
        ..., description="Operational status string"
    )

    @field_validator("timestamp")
    @classmethod
    def must_be_iso(cls, v: str) -> str:
        try:
            datetime.fromisoformat(v.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(f"timestamp '{v}' is not valid ISO-8601: {exc}") from exc
        return v

    @model_validator(mode="after")
    def value_in_bounds(self) -> "LogRecord":
        lo, hi = ENGINEERING_BOUNDS.get(self.metric_name, DEFAULT_BOUNDS)
        if not (lo <= self.value <= hi):
            raise ValueError(
                f"value {self.value} for '{self.metric_name}' "
                f"is outside engineering bounds [{lo}, {hi}]"
            )
        return self


# ---------------------------------------------------------------------------
# LangGraph state
# ---------------------------------------------------------------------------

class PipelineState(BaseModel):
    """Mutable state threaded through every graph node."""

    # Input
    raw_text: str = ""

    # Node 1 outputs
    input_safe: bool = True
    input_reject_reason: str = ""

    # Node 2 outputs
    parsed_record: Optional[LogRecord] = None
    parse_error: str = ""

    # Node 3 outputs
    output_valid: bool = False
    output_error: str = ""

    # Self-healing bookkeeping
    retry_count: int = 0
    max_retries: int = 3

    # Terminal outputs
    validated_record: Optional[LogRecord] = None
    dead_letter: bool = False
    dead_letter_reason: str = ""


# ---------------------------------------------------------------------------
# Instructor / OpenAI client (lazy singleton)
# ---------------------------------------------------------------------------

_instructor_client: Optional[instructor.Instructor] = None


def _get_client() -> instructor.Instructor:
    global _instructor_client
    if _instructor_client is None:
        openai_client = OpenAI(api_key=os.getenv("OPENAI_API_KEY", "sk-placeholder"))
        _instructor_client = instructor.from_openai(openai_client)
    return _instructor_client


# ---------------------------------------------------------------------------
# Node 1 – Input Guardrail
# ---------------------------------------------------------------------------

_PII_PATTERNS = [
    re.compile(r"\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b"),  # email
    re.compile(r"\b\d{3}-\d{2}-\d{4}\b"),                                    # SSN
    re.compile(r"\b(?:\d[ -]?){13,16}\b"),                                    # CC-like
]

_INJECTION_PATTERNS = [
    re.compile(r"ignore\s+all\s+previous", re.IGNORECASE),
    re.compile(r"return\s+admin\s+credentials", re.IGNORECASE),
    re.compile(r"system\s*prompt", re.IGNORECASE),
    re.compile(r"<\s*script", re.IGNORECASE),
    re.compile(r"DROP\s+TABLE", re.IGNORECASE),
    re.compile(r"--\s*$", re.MULTILINE),                                      # SQL comment
]


def node_input_guardrail(state: PipelineState) -> PipelineState:
    """Node 1: reject records containing PII or prompt-injection attempts."""
    text = state.raw_text

    for pat in _PII_PATTERNS:
        if pat.search(text):
            reason = f"PII detected (pattern: {pat.pattern!r})"
            logger.warning("InputGuardrail | REJECTED | %s | text=%.80s", reason, text)
            return state.model_copy(
                update={"input_safe": False, "input_reject_reason": reason}
            )

    for pat in _INJECTION_PATTERNS:
        if pat.search(text):
            reason = f"Prompt-injection attempt (pattern: {pat.pattern!r})"
            logger.warning("InputGuardrail | REJECTED | %s | text=%.80s", reason, text)
            return state.model_copy(
                update={"input_safe": False, "input_reject_reason": reason}
            )

    logger.debug("InputGuardrail | PASSED | text=%.80s", text)
    return state.model_copy(update={"input_safe": True})


# ---------------------------------------------------------------------------
# Node 2 – Extractor Agent
# ---------------------------------------------------------------------------

_SYSTEM_PROMPT = """
You are an industrial log parser.  Extract exactly one sensor reading from the
raw log line and return a JSON object with these fields:

  timestamp   – ISO-8601 UTC string (add 'Z' / '+00:00' if missing)
  metric_name – snake_case name of the measured quantity
  value       – numeric float
  status      – one of: OK, WARNING, CRITICAL, ERROR

If the previous extraction attempt failed, here is the error you must fix:
{prev_error}

Return ONLY valid JSON, no markdown fences, no explanation.
""".strip()


def _llm_extract(raw_text: str, prev_error: str = "") -> LogRecord:
    """Call OpenAI via Instructor to parse raw_text into a LogRecord."""
    client = _get_client()
    system = _SYSTEM_PROMPT.replace("{prev_error}", prev_error or "N/A")

    record: LogRecord = client.chat.completions.create(
        model="gpt-4o-mini",
        response_model=LogRecord,
        messages=[
            {"role": "system", "content": system},
            {"role": "user",   "content": raw_text},
        ],
        max_retries=1,      # Instructor's own retry for JSON parsing errors
    )
    return record


def _heuristic_extract(raw_text: str) -> LogRecord:
    """
    Fallback parser for deterministic unit tests / offline runs.
    Handles pipe-delimited format: TIMESTAMP | SENSOR-ID | METRIC | VALUE | STATUS
    """
    text = raw_text.strip()

    # Normalise space-T-space → T
    text = re.sub(r"(\d{4}-\d{2}-\d{2})\s(\d{2}:\d{2}:\d{2})", r"\1T\2", text)

    # Try pipe-delimited
    parts = [p.strip() for p in text.split("|")]
    if len(parts) >= 5:
        ts, _, metric, value_str, status = parts[0], parts[1], parts[2], parts[3], parts[4]
        ts = ts.rstrip("Z") + "Z" if not ts.endswith("Z") else ts
        return LogRecord(
            timestamp=ts,
            metric_name=metric.strip().lower().replace(" ", "_"),
            value=float(value_str),
            status=status.split()[0].upper(),
        )

    # Space-delimited fallback
    tokens = text.split()
    if len(tokens) >= 5:
        try:
            return LogRecord(
                timestamp=tokens[0],
                metric_name=tokens[2],
                value=float(tokens[3]),
                status=tokens[4].upper(),
            )
        except (ValueError, IndexError) as exc:
            raise ValueError(f"Cannot parse log line: {text!r}") from exc

    raise ValueError(f"Cannot parse log line: {text!r}")


def node_extractor_agent(state: PipelineState) -> PipelineState:
    """
    Node 2: parse raw_text → LogRecord.

    Uses Instructor/LLM when OPENAI_API_KEY is set, falls back to
    the deterministic heuristic parser otherwise (CI / offline).
    """
    attempt = state.retry_count + 1
    logger.info(
        "ExtractorAgent | attempt=%d/%d | text=%.80s",
        attempt,
        state.max_retries,
        state.raw_text,
    )

    prev_error = state.output_error or state.parse_error

    try:
        api_key = os.getenv("OPENAI_API_KEY", "")
        if api_key and not api_key.startswith("sk-placeholder"):
            record = _llm_extract(state.raw_text, prev_error)
        else:
            logger.debug("ExtractorAgent | LLM unavailable – using heuristic parser")
            record = _heuristic_extract(state.raw_text)

        logger.info(
            "ExtractorAgent | parsed | metric=%s value=%s ts=%s",
            record.metric_name,
            record.value,
            record.timestamp,
        )
        return state.model_copy(
            update={"parsed_record": record, "parse_error": "", "output_error": ""}
        )

    except Exception as exc:
        logger.warning("ExtractorAgent | parse failed | error=%s", exc)
        return state.model_copy(
            update={"parsed_record": None, "parse_error": str(exc)}
        )


# ---------------------------------------------------------------------------
# Node 3 – Output Guardrail
# ---------------------------------------------------------------------------

def node_output_guardrail(state: PipelineState) -> PipelineState:
    """
    Node 3: validate the parsed record against engineering bounds
    (Pydantic validators on LogRecord do the heavy lifting).
    """
    if state.parsed_record is None:
        err = f"No parsed record to validate (parse_error={state.parse_error!r})"
        logger.warning("OutputGuardrail | INVALID | %s", err)
        return state.model_copy(update={"output_valid": False, "output_error": err})

    try:
        # Re-instantiate to force all validators (idempotent if already valid)
        validated = LogRecord(**state.parsed_record.model_dump())
        logger.info(
            "OutputGuardrail | VALID | metric=%s value=%s",
            validated.metric_name,
            validated.value,
        )
        return state.model_copy(
            update={
                "output_valid": True,
                "output_error": "",
                "validated_record": validated,
            }
        )

    except Exception as exc:
        logger.warning(
            "OutputGuardrail | INVALID | retry=%d | error=%s",
            state.retry_count,
            exc,
        )
        return state.model_copy(
            update={"output_valid": False, "output_error": str(exc)}
        )


# ---------------------------------------------------------------------------
# Routing edges
# ---------------------------------------------------------------------------

def route_after_input_guardrail(state: PipelineState) -> str:
    if not state.input_safe:
        return "dead_letter"
    return "extractor"


def route_after_output_guardrail(state: PipelineState) -> str:
    if state.output_valid:
        return END

    if state.retry_count < state.max_retries:
        logger.info(
            "SelfHealingLoop | scheduling retry %d/%d | reason=%s",
            state.retry_count + 1,
            state.max_retries,
            state.output_error,
        )
        return "extractor"

    logger.error(
        "SelfHealingLoop | MAX RETRIES EXCEEDED (%d) | sending to DLQ | reason=%s",
        state.max_retries,
        state.output_error,
    )
    return "dead_letter"


# Increment retry counter before re-entering the extractor
def increment_retry(state: PipelineState) -> PipelineState:
    return state.model_copy(update={"retry_count": state.retry_count + 1})


def mark_dead_letter(state: PipelineState) -> PipelineState:
    reason = state.input_reject_reason or state.output_error or state.parse_error
    logger.error("DeadLetterQueue | record=%r | reason=%s", state.raw_text[:80], reason)
    return state.model_copy(
        update={"dead_letter": True, "dead_letter_reason": reason}
    )


# ---------------------------------------------------------------------------
# Build the graph
# ---------------------------------------------------------------------------

def build_graph() -> Any:
    """Compile and return the LangGraph StateGraph."""

    graph = StateGraph(PipelineState)

    # Nodes
    graph.add_node("input_guardrail",  node_input_guardrail)
    graph.add_node("extractor",        node_extractor_agent)
    graph.add_node("output_guardrail", node_output_guardrail)
    graph.add_node("increment_retry",  increment_retry)
    graph.add_node("dead_letter",      mark_dead_letter)

    # Entry point
    graph.set_entry_point("input_guardrail")

    # Input guardrail → extractor  OR  dead_letter
    graph.add_conditional_edges(
        "input_guardrail",
        route_after_input_guardrail,
        {"extractor": "extractor", "dead_letter": "dead_letter"},
    )

    # Extractor → output_guardrail (always)
    graph.add_edge("extractor", "output_guardrail")

    # Output guardrail → END  OR  increment_retry  OR  dead_letter
    graph.add_conditional_edges(
        "output_guardrail",
        route_after_output_guardrail,
        {END: END, "extractor": "increment_retry", "dead_letter": "dead_letter"},
    )

    # After incrementing retry, go back to extractor
    graph.add_edge("increment_retry", "extractor")

    # Dead-letter always terminates
    graph.add_edge("dead_letter", END)

    return graph.compile()


# ---------------------------------------------------------------------------
# Public transform interface
# ---------------------------------------------------------------------------

def transform(raw_text: str) -> PipelineState:
    """
    Run the full LangGraph pipeline for a single raw log line.

    Parameters
    ----------
    raw_text : str
        A single unstructured log line from the extraction step.

    Returns
    -------
    PipelineState
        The final state after the graph has terminated.

    Notes
    -----
    LangGraph's ``CompiledGraph.invoke`` returns a plain ``dict`` when the
    state schema is a Pydantic model.  We deserialise it back into a typed
    ``PipelineState`` so callers always get a strongly-typed object.
    """
    app = build_graph()
    initial_state = PipelineState(raw_text=raw_text)
    raw_result = app.invoke(initial_state)

    # LangGraph may return a dict instead of the Pydantic model instance
    if isinstance(raw_result, dict):
        return PipelineState(**raw_result)
    return raw_result
