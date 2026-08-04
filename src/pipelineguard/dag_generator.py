"""
DAG Generator.

Generates a real, runnable Airflow DAG file that runs the already-generated
dbt model, plus two independent, generation-time checks built from real
DataHub data already sitting on ContextBundle/TableContext:

1. Freshness/schedule check — compares the DAG's schedule against each
   upstream table's real 'Data Freshness SLA' structured property, in
   BOTH directions:
     - too_frequent: DAG runs more often than the source is guaranteed
       fresh (wasteful — re-running against data that hasn't changed yet).
     - stale: DAG runs less often than the source refreshes (risk —
       results may be served stale for up to one SLA interval).
   Earlier versions of this check only caught the too_frequent direction;
   a weekly DAG against a Daily SLA was incorrectly reported as "OK,
   schedule aligns" when it should have been flagged as stale. Fixed
   2026-08-04 — see FreshnessCheck.direction.
2. Quality severity gate — reads a target table's real DataHub tags
   ('critical' vs not) and gates the DAG's failure behavior accordingly:
   critical targets raise hard on a quality violation, non-critical
   targets log a warning and continue. This directly implements the
   healthcare dataset's own stated scenario: "halt billing but let
   demographics continue" (see static-assets/datasets/healthcare/README.md).

SCOPE, STATED EXPLICITLY for BOTH checks (do not expand without a
deliberate decision):
- Neither check makes new DataHub/MCP calls beyond what ContextBundle
  and one extra build_table_context() call (for the target table) already
  provide. No new write-back surface either.
- Neither check queries a live warehouse. There is no DB-level "count how
  many rows actually violated the rule right now" check here — that would
  require warehouse credentials this project does not have configured,
  and PipelineGuard's own live investigation found no reliable
  last-ingested/live-quality-signal exposed via the MCP server or GraphQL
  schema in this DataHub instance. Both checks are GENERATION-TIME POLICY
  GATES grounded in real DataHub governance data (SLA values, severity
  tags), not live runtime data checks. Say so plainly in the PR summary
  and generated DAG's own docstring; don't overclaim. A natural next step
  (not built here) would wire these into real dbt tests/assertions that
  DO run against live data — flagged as a stretch goal, not silently
  implied to already exist.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import timedelta
from typing import Literal

from .context_fetcher import ContextBundle

# --------------------------------------------------------------------------
# Known SLA label -> max acceptable staleness.
# "Daily" confirmed live (2026-07-21) on the fiction-retail datapack's
# `orders` table. Others are common-sense extensions, NOT yet observed —
# if one of these shows up in your own datapack and looks wrong, it's a
# code assumption to fix, not a DataHub fact to trust blindly.
# --------------------------------------------------------------------------
SLA_INTERVALS: dict[str, timedelta] = {
    "hourly": timedelta(hours=1),
    "daily": timedelta(days=1),
    "weekly": timedelta(weeks=1),
    "monthly": timedelta(days=30),
}

# --------------------------------------------------------------------------
# CLI-facing schedule presets. These are PipelineGuard's own defined
# options (not pulled from DataHub) — a deliberate, explicit mapping from
# a human-friendly keyword to (cron string, interval) so the freshness
# comparison never has to parse an arbitrary cron expression.
# --------------------------------------------------------------------------
SCHEDULE_PRESETS: dict[str, tuple[str, timedelta]] = {
    "hourly": ("0 * * * *", timedelta(hours=1)),
    "every_6h": ("0 */6 * * *", timedelta(hours=6)),
    "daily": ("0 6 * * *", timedelta(days=1)),
    "weekly": ("0 6 * * 1", timedelta(weeks=1)),
}

# --------------------------------------------------------------------------
# Severity tag this project treats as "halt hard" for the quality gate.
# 'critical' is the exact tag name confirmed live on the healthcare
# datapack's mart_billing table (see add_metadata.py's TAG_ASSIGNMENTS).
# Any other tag value (or no tag at all) falls back to warn-and-continue —
# deliberately conservative: we only escalate to a hard halt on an
# explicit, real 'critical' tag, never assume severity from absence.
# --------------------------------------------------------------------------
CRITICAL_SEVERITY_TAG = "critical"

MismatchDirection = Literal["too_frequent", "stale"]


class DagGenerationError(RuntimeError):
    """Raised when the DAG cannot be generated from the given bundle."""


@dataclass
class FreshnessCheck:
    table_urn: str
    table_name: str
    sla_raw: str | None            # exact string from DataHub, or None if absent
    sla_known: bool                # True if sla_raw matched a known SLA_INTERVALS key
    mismatch: bool | None          # True/False if checkable, None if sla_raw is None/unknown
    direction: MismatchDirection | None = None  # only set when mismatch is True


@dataclass
class QualityGate:
    target_table_name: str
    target_table_urn: str
    target_tags: list[str]
    is_critical: bool              # True iff CRITICAL_SEVERITY_TAG is a real tag on the target


@dataclass
class DagGenerationResult:
    dag_code: str
    dag_file_name: str
    freshness_checks: list[FreshnessCheck] = field(default_factory=list)
    has_mismatch: bool = False
    quality_gate: QualityGate | None = None
    summary: str = ""


def _normalize_sla(raw: str) -> str:
    return raw.strip().lower()


def check_freshness_alignment(
    bundle: ContextBundle, schedule_interval: timedelta
) -> list[FreshnessCheck]:
    """
    For each table in the bundle, compares its real DataHub 'Data
    Freshness SLA' structured property (if present) against the DAG's
    proposed schedule interval, in BOTH directions. Reads only data
    already fetched onto ContextBundle — no new DataHub calls happen here.

    - too_frequent: schedule_interval < sla_interval — the DAG re-runs
      more often than the source is guaranteed to have new data. Wasteful,
      not a correctness risk, but worth flagging.
    - stale: schedule_interval > sla_interval — the DAG runs less often
      than the source refreshes. Real risk: results may be served stale
      for up to one full SLA interval between runs.
    """
    checks: list[FreshnessCheck] = []
    for t in bundle.tables.values():
        sla_raw = t.structured_properties.get("Data Freshness SLA")
        if not sla_raw:
            checks.append(
                FreshnessCheck(
                    table_urn=t.urn, table_name=t.name or t.urn,
                    sla_raw=None, sla_known=False, mismatch=None,
                )
            )
            continue

        key = _normalize_sla(sla_raw)
        if key not in SLA_INTERVALS:
            checks.append(
                FreshnessCheck(
                    table_urn=t.urn, table_name=t.name or t.urn,
                    sla_raw=sla_raw, sla_known=False, mismatch=None,
                )
            )
            continue

        sla_interval = SLA_INTERVALS[key]
        if schedule_interval < sla_interval:
            mismatch, direction = True, "too_frequent"
        elif schedule_interval > sla_interval:
            mismatch, direction = True, "stale"
        else:
            mismatch, direction = False, None

        checks.append(
            FreshnessCheck(
                table_urn=t.urn, table_name=t.name or t.urn,
                sla_raw=sla_raw, sla_known=True, mismatch=mismatch,
                direction=direction,
            )
        )
    return checks


def build_quality_gate(target_table_name: str, target_table_urn: str, target_tags: list[str]) -> QualityGate:
    """
    Determines severity purely from a real DataHub tag already fetched
    for the target table — no inference, no keyword guessing on the
    table name itself. is_critical is True iff CRITICAL_SEVERITY_TAG is
    literally present in target_tags.
    """
    is_critical = CRITICAL_SEVERITY_TAG in [t.lower() for t in target_tags]
    return QualityGate(
        target_table_name=target_table_name,
        target_table_urn=target_table_urn,
        target_tags=target_tags,
        is_critical=is_critical,
    )


def _render_freshness_docstring_block(checks: list[FreshnessCheck]) -> str:
    lines = []
    for c in checks:
        if c.sla_raw is None:
            lines.append(f"#   - {c.table_name}: no 'Data Freshness SLA' set in DataHub")
        elif not c.sla_known:
            lines.append(
                f"#   - {c.table_name}: SLA = '{c.sla_raw}' (unrecognized label — "
                f"not compared against schedule, verify manually)"
            )
        elif c.mismatch and c.direction == "too_frequent":
            lines.append(
                f"#   - {c.table_name}: SLA = '{c.sla_raw}' -> MISMATCH (too frequent): "
                f"this DAG's schedule runs more often than the source is guaranteed fresh"
            )
        elif c.mismatch and c.direction == "stale":
            lines.append(
                f"#   - {c.table_name}: SLA = '{c.sla_raw}' -> MISMATCH (stale): "
                f"this DAG's schedule runs less often than the source refreshes — "
                f"results may be served stale for up to one SLA interval"
            )
        else:
            lines.append(f"#   - {c.table_name}: SLA = '{c.sla_raw}' -> OK, schedule aligns")
    return "\n".join(lines)


def _render_quality_gate_docstring_block(gate: QualityGate | None) -> str:
    if gate is None:
        return "#   (no --target-table given — quality gate not applied)"
    tags_str = ", ".join(gate.target_tags) if gate.target_tags else "(no tags)"
    verdict = (
        "HARD HALT on quality violation (target tagged 'critical' in DataHub)"
        if gate.is_critical
        else "WARN-AND-CONTINUE on quality violation (target not tagged 'critical' in DataHub)"
    )
    return (
        f"#   - Target: {gate.target_table_name} (tags: {tags_str})\n"
        f"#   - Behavior: {verdict}"
    )


def generate_airflow_dag(
    bundle: ContextBundle,
    request: str,
    model_name: str,
    schedule_key: str,
    dbt_project_dir: str = "/path/to/your/dbt/project",
    warn_only: bool = False,
    quality_gate: QualityGate | None = None,
) -> DagGenerationResult:
    """
    Builds a real Airflow DAG file (as source text, not executed here) that
    runs `dbt run --select <model_name>`, gated by up to two independent
    generation-time checks built from real DataHub context:

    - Freshness/schedule check: unless warn_only=True, fails fast if the
      DAG's schedule is either stricter (too_frequent) or looser (stale)
      than any upstream table's real DataHub 'Data Freshness SLA'.
    - Quality severity gate (new): if quality_gate is given and
      quality_gate.is_critical is True, fails fast on the quality-check
      task; otherwise the quality-check task warns and lets the DAG
      continue. Pass quality_gate=None to skip this check entirely.

    dbt_project_dir is a REQUIRED placeholder, not a discovered value —
    PipelineGuard has no DataHub-sourced signal for where the user's dbt
    project actually lives on the Airflow worker's filesystem.
    """
    if schedule_key not in SCHEDULE_PRESETS:
        raise DagGenerationError(
            f"Unknown schedule '{schedule_key}'. Choose one of: "
            f"{', '.join(SCHEDULE_PRESETS)}"
        )
    cron, interval = SCHEDULE_PRESETS[schedule_key]

    checks = check_freshness_alignment(bundle, interval)
    has_mismatch = any(c.mismatch for c in checks)

    dag_id = f"pipelineguard_{model_name}"
    task_id_dbt = "run_dbt_model"
    task_id_freshness_check = "check_freshness_sla_alignment"
    task_id_quality_gate = "quality_severity_gate"

    freshness_comment_block = _render_freshness_docstring_block(checks)
    quality_comment_block = _render_quality_gate_docstring_block(quality_gate)

    # -- freshness check task --
    too_frequent_tables = [c.table_name for c in checks if c.mismatch and c.direction == "too_frequent"]
    stale_tables = [c.table_name for c in checks if c.mismatch and c.direction == "stale"]
    mismatched_tables = too_frequent_tables + stale_tables

    freshness_task_code = ""
    freshness_wiring = ""
    if mismatched_tables and not warn_only:
        message_parts = []
        if too_frequent_tables:
            message_parts.append(
                f"scheduled MORE often than the SLA guarantees fresh data for: {too_frequent_tables!r}"
            )
        if stale_tables:
            message_parts.append(
                f"scheduled LESS often than the source refreshes (stale risk) for: {stale_tables!r}"
            )
        message_body = "; and ".join(message_parts)

        freshness_task_code = f'''

def _assert_freshness_alignment(**context) -> None:
    """
    Fails this DAG run before dbt executes. This DAG's schedule
    ({schedule_key!r}, cron {cron!r}) does not align with DataHub's
    'Data Freshness SLA' for one or more upstream tables:
    too_frequent={too_frequent_tables!r}, stale={stale_tables!r}.
    This check uses ONLY the SLA value read from DataHub at DAG-generation
    time — it does not re-check DataHub at run time. If the SLA has since
    changed, regenerate this DAG with PipelineGuard.
    """
    from airflow.exceptions import AirflowException
    raise AirflowException(
        "PipelineGuard freshness/schedule mismatch: this DAG is {message_body}. "
        "Either adjust this DAG's schedule or confirm with the data owner "
        "that the SLA is stale, then regenerate."
    )
'''
        freshness_wiring = f'''
    freshness_check = PythonOperator(
        task_id="{task_id_freshness_check}",
        python_callable=_assert_freshness_alignment,
    )
'''

    # -- quality severity gate task --
    quality_task_code = ""
    quality_wiring = ""
    if quality_gate is not None:
        if quality_gate.is_critical:
            quality_task_code = f'''

def _quality_severity_gate(**context) -> None:
    """
    HARD HALT gate. Target table '{quality_gate.target_table_name}' is
    tagged 'critical' in DataHub (tags: {quality_gate.target_tags}).

    This is a GENERATION-TIME POLICY GATE, not a live data check: it does
    not query the warehouse for actual quality-violation counts right now
    (PipelineGuard has no warehouse credentials configured, and no
    reliable live quality signal was found exposed via the DataHub MCP
    server in this environment). Replace the body of this function with
    a real assertion (e.g. a dbt test result check, or a direct row-count
    query against your warehouse) before relying on this in production —
    what's grounded in real DataHub data here is WHICH behavior applies
    (halt vs warn), not a live measurement of current data quality.
    """
    from airflow.exceptions import AirflowException
    raise AirflowException(
        "PipelineGuard quality gate: target '{quality_gate.target_table_name}' "
        "is tagged 'critical' in DataHub. This is a placeholder hard-halt — "
        "wire in a real dbt test or warehouse query here before production use. "
        "See this function's docstring for what is and is not verified."
    )
'''
        else:
            tags_repr = repr(quality_gate.target_tags)
            quality_task_code = f'''

def _quality_severity_gate(**context) -> None:
    """
    WARN-AND-CONTINUE gate. Target table '{quality_gate.target_table_name}'
    is NOT tagged 'critical' in DataHub (tags: {tags_repr}), so a quality
    issue here logs a warning rather than halting the DAG.

    Same scope note as the critical-path version: this is a
    GENERATION-TIME POLICY GATE based on a real DataHub tag, not a live
    data check. Replace this with a real assertion before production use.
    """
    import logging
    logging.getLogger("airflow.task").warning(
        "PipelineGuard quality gate: target '{quality_gate.target_table_name}' "
        "is not tagged 'critical' in DataHub (tags: {tags_repr}). Continuing "
        "without halting. Wire in a real dbt test or warehouse query here "
        "before relying on this in production."
    )
'''
        quality_wiring = f'''
    quality_gate_task = PythonOperator(
        task_id="{task_id_quality_gate}",
        python_callable=_quality_severity_gate,
    )
'''

    # -- assemble task dependency chain --
    chain_parts = []
    if freshness_wiring:
        chain_parts.append("freshness_check")
    if quality_wiring:
        chain_parts.append("quality_gate_task")
    chain_parts.append("dbt_task")
    dependency_line = " >> ".join(chain_parts) if len(chain_parts) > 1 else ""

    extra_imports = ""
    if freshness_task_code or quality_task_code:
        extra_imports = "from airflow.operators.python import PythonOperator\n"

    dag_code = f'''"""
Auto-generated by PipelineGuard from DataHub context. DO NOT hand-edit
without regenerating — changes here won't be reflected back in DataHub.

Request: {request!r}
Model: {model_name}
Generated schedule preset: {schedule_key!r} (cron: {cron!r})

Freshness SLA check (from real DataHub 'Data Freshness SLA' structured
properties, read at generation time — NOT a live runtime check):
{freshness_comment_block}

Quality severity gate (from real DataHub tags on the target table, read
at generation time — NOT a live data-quality measurement):
{quality_comment_block}

SCOPE NOTE: this DAG is not written back to DataHub as a DataFlow/DataJob
entity. Only the dbt model it runs is tagged + lineage-linked in DataHub
(see PipelineGuard's write-back step for the dbt model itself). Both
checks above are generation-time policy gates grounded in real DataHub
data, not live runtime data checks — see each check function's own
docstring in this file for exactly what is and is not verified.
"""
from __future__ import annotations

from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
{extra_imports}{freshness_task_code}{quality_task_code}
DBT_PROJECT_DIR = "{dbt_project_dir}"  # TODO: set to your real dbt project path

with DAG(
    dag_id="{dag_id}",
    description="PipelineGuard-generated DAG for model: {model_name}",
    schedule_interval="{cron}",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["pipelineguard", "agent-generated"],
) as dag:

    dbt_task = BashOperator(
        task_id="{task_id_dbt}",
        bash_command=f"cd {{DBT_PROJECT_DIR}} && dbt run --select {model_name}",
    )
{freshness_wiring}{quality_wiring}
    {dependency_line if dependency_line else "# (no upstream checks configured)"}
'''

    summary_lines = [f"Freshness/schedule check (preset: {schedule_key}, cron: {cron}):"]
    for c in checks:
        if c.sla_raw is None:
            summary_lines.append(f"  - {c.table_name}: no SLA set in DataHub")
        elif not c.sla_known:
            summary_lines.append(f"  - {c.table_name}: SLA '{c.sla_raw}' unrecognized, not checked")
        elif c.mismatch and c.direction == "too_frequent":
            summary_lines.append(f"  - {c.table_name}: SLA '{c.sla_raw}' — ⚠ MISMATCH (too frequent)")
        elif c.mismatch and c.direction == "stale":
            summary_lines.append(f"  - {c.table_name}: SLA '{c.sla_raw}' — ⚠ MISMATCH (stale)")
        else:
            summary_lines.append(f"  - {c.table_name}: SLA '{c.sla_raw}' — OK")
    if has_mismatch and not warn_only:
        summary_lines.append(
            "  This DAG will raise AirflowException at run time until the "
            "schedule/SLA mismatch(es) above are resolved (pass --dag-warn-only "
            "to generate a non-blocking version instead)."
        )

    if quality_gate is not None:
        summary_lines.append(f"\nQuality severity gate (target: {quality_gate.target_table_name}):")
        summary_lines.append(f"  Real DataHub tags: {', '.join(quality_gate.target_tags) or '(none)'}")
        if quality_gate.is_critical:
            summary_lines.append(
                "  Tagged 'critical' → generated DAG HALTS hard on a quality "
                "violation (placeholder assertion — wire in a real check before prod)."
            )
        else:
            summary_lines.append(
                "  Not tagged 'critical' → generated DAG WARNS and continues on a "
                "quality violation (placeholder assertion — wire in a real check before prod)."
            )

    return DagGenerationResult(
        dag_code=dag_code,
        dag_file_name=f"{dag_id}.py",
        freshness_checks=checks,
        has_mismatch=has_mismatch,
        quality_gate=quality_gate,
        summary="\n".join(summary_lines),
    )