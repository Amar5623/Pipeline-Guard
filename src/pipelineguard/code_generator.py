"""
Code Generator.

Turns a natural-language request ("join orders and customers") plus a
real ContextBundle (from context_fetcher.py) into a grounded prompt, and
generates a dbt SQL model from it.

Provider-agnostic by design: LLMClient is a minimal Protocol. The actual
Groq/Gemini/etc. implementation is a separate small adapter class — swap
it in generate_dbt_model() without touching prompt construction.

UPDATE (2026-07-21): the prompt now includes each glossary term's real
DataHub description (context_fetcher.py's glossary_term_descriptions),
plus a generation rule that turns validity language actually written in
those descriptions (e.g. healthcare's billing_amount term: "Must always
be a positive number... Negative values indicate data entry errors")
into real SQL guard clauses. This is deliberately generic — it works for
any glossary description phrased as a rule, not hardcoded to healthcare's
specific terms. Distinct from DataHub's native Assertion/quality-monitoring
feature: Assertions check data already in the warehouse at runtime; this
enforces the rule inside the generated pipeline code itself, at
generation time, before the data ever reaches that table.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Protocol

from .context_fetcher import ContextBundle, TableContext


class LLMClient(Protocol):
    """Minimal interface any provider adapter must satisfy."""

    def generate(self, prompt: str) -> str:
        """Return raw model output for a single-turn prompt."""
        ...


@dataclass
class GenerationResult:
    sql: str
    context_summary: str  # human-readable explanation of what informed generation
    pii_columns_excluded: dict[str, list[str]]  # table_urn -> PII cols verified NOT in generated SQL
    pii_columns_included: dict[str, list[str]]  # table_urn -> PII cols verified PRESENT in generated SQL
    # ^ Both fields are computed by scanning the actual generated SQL text
    # (see _find_pii_in_sql below), never assumed from the DataHub tag list
    # alone. A PII column DataHub flags on a table is not automatically
    # "excluded" just because the prompt asked for that — the LLM can ignore
    # instructions, or legitimately need an ID/FK-type PII column as a join
    # key. We report what's actually in the output, not what we hoped would
    # happen.
    quality_guard_terms: dict[str, list[str]]  # table_urn -> glossary term names
    # whose description was surfaced to the LLM as a candidate validity
    # rule. This does NOT confirm the LLM actually added a guard clause for
    # each — same principle as PII: report what was surfaced as context,
    # verification of what's actually in the SQL is a separate, honest step
    # (see _find_guard_evidence_in_sql below).


def _format_table_context(table: TableContext) -> str:
    """
    Renders one TableContext as a compact, LLM-readable block. This is the
    core of "grounded in real context, not assumptions" — every fact here
    came from a live DataHub call, not training data.
    """
    lines = [
        f"### Table: {table.name} (platform: {table.platform})",
        f"URN: {table.urn}",
    ]
    if table.description:
        lines.append(f"Description: {table.description}")
    if table.owners:
        lines.append(f"Owners: {', '.join(table.owners)}")
    if table.glossary_terms:
        lines.append(f"Glossary terms: {', '.join(table.glossary_terms)}")
    if table.glossary_term_descriptions:
        lines.append("Glossary term definitions (from DataHub, verbatim):")
        for term_name, desc in table.glossary_term_descriptions.items():
            lines.append(f"  - {term_name}: {desc}")
    if table.tags:
        lines.append(f"Tags: {', '.join(table.tags)}")
    if table.structured_properties:
        props = ", ".join(f"{k}={v}" for k, v in table.structured_properties.items())
        lines.append(f"Governance properties: {props}")
    if table.upstream_urns:
        lines.append(f"Upstream sources ({len(table.upstream_urns)}): {table.upstream_urns[0]}"
                      + (" ..." if len(table.upstream_urns) > 1 else ""))

    lines.append("\nColumns:")
    for col in table.columns:
        markers = []
        if any("pii" in t.lower() for t in col.tags + col.glossary_terms):
            markers.append("PII")
        marker_str = f" [{', '.join(markers)}]" if markers else ""
        desc = f" — {col.description}" if col.description else ""
        lines.append(f"  - {col.name} ({col.type}){marker_str}{desc}")

    pii_cols = table.pii_columns()
    if pii_cols:
        lines.append(
            f"\n⚠ PII COLUMNS ON THIS TABLE: {', '.join(pii_cols)}. "
            f"Exclude these from the SELECT list entirely UNLESS a column is "
            f"acting strictly as a join/foreign key (e.g. it is the key used "
            f"in an ON clause to connect this table to another) or the user's "
            f"request explicitly names that column or a purpose that requires "
            f"it (e.g. \"include billing address for fraud review\"). A PII "
            f"column used only as a join key should still not be selected "
            f"into the final output columns unless requested — use it in the "
            f"ON clause only. Never use SELECT * on this table."
        )

    return "\n".join(lines)


def build_generation_prompt(bundle: ContextBundle, request: str) -> str:
    """
    Assembles the full prompt sent to the LLM: the user's request, plus
    every table's real DataHub context, plus generation rules that make
    the governance-awareness pitch concrete (not just "be careful with PII"
    but specific, table-by-table instructions).
    """
    table_blocks = "\n\n".join(_format_table_context(t) for t in bundle.tables.values())

    return f"""You are generating a dbt SQL model. Follow these rules strictly:

1. Use ONLY the tables, columns, and column types listed below — they are
   the real, current schema from DataHub. Do not invent columns.
2. Any column marked [PII] must be excluded from the SELECT list unless
   the user's request explicitly names that column or a purpose that
   requires it (e.g. "include billing address for fraud review"). If a
   PII column is needed only to join two tables together, use it in the
   ON clause but do NOT add it to the SELECT list unless it was requested.
3. Never use `SELECT *`.
4. If a "Glossary term definitions" section below states a data validity
   rule for a column (e.g. "must always be positive", "must always
   precede X", "indicates a data entry error/bug if condition Y holds"),
   add a real SQL guard clause enforcing that rule — a WHERE filter
   excluding invalid rows, or a CASE flagging them, whichever fits the
   request. Add a one-line comment above the guard clause citing the
   glossary term name it came from (e.g. "-- guard: billing_amount must
   be positive per DataHub glossary term 'billing_amount'"). Do NOT add
   guard clauses for terms whose description is purely definitional
   (no stated validity rule) — only act on descriptions that actually
   assert a constraint.
5. Add a one-line SQL comment above the SELECT explaining the join logic.
6. Output ONLY the SQL — no markdown fences, no prose before or after.

## Real DataHub context for the tables involved

{table_blocks}

## User request

{request}

## Generate the dbt model SQL now:
"""


def _find_pii_in_sql(sql: str, pii_columns: list[str]) -> set[str]:
    """
    Returns the subset of pii_columns that literally appear in the
    generated SQL, matched as whole identifiers (word boundaries, case
    insensitive) so e.g. "email" doesn't false-match inside "email_domain".

    This is the ground-truth check the old code was missing: it doesn't
    matter what the prompt asked for or what DataHub tags a column as PII
    in the abstract — what matters for a governance-safety claim is
    whether that column name shows up in the SQL we're about to ship.
    """
    present = set()
    for col in pii_columns:
        pattern = r"\b" + re.escape(col) + r"\b"
        if re.search(pattern, sql, flags=re.IGNORECASE):
            present.add(col)
    return present


def _terms_with_validity_language(descriptions: dict[str, str]) -> list[str]:
    """
    Flags glossary terms whose description contains simple, explicit
    validity-rule language, so the PR summary can report which terms were
    plausible guard-clause candidates surfaced to the LLM. Deliberately
    conservative keyword matching — this is a surfacing heuristic for the
    summary, not a claim about what the LLM did with it (that's checked
    separately against the actual SQL, see below).
    """
    markers = ("must always", "must be", "indicate", "should not", "cannot be", "invalid")
    return [
        name for name, desc in descriptions.items()
        if any(m in desc.lower() for m in markers)
    ]


def generate_dbt_model(
    bundle: ContextBundle,
    request: str,
    llm_client: LLMClient,
) -> GenerationResult:
    """
    Full generation flow: build the grounded prompt, call the LLM, and
    package the result with a human-readable summary of what DataHub
    context informed it (for the PR description / demo).
    """
    prompt = build_generation_prompt(bundle, request)
    sql = llm_client.generate(prompt).strip()

    pii_excluded: dict[str, list[str]] = {}
    pii_included: dict[str, list[str]] = {}
    quality_guard_terms: dict[str, list[str]] = {}

    for t in bundle.tables.values():
        table_pii_cols = t.pii_columns()
        if table_pii_cols:
            present = _find_pii_in_sql(sql, table_pii_cols)
            excluded = [c for c in table_pii_cols if c not in present]
            included = [c for c in table_pii_cols if c in present]
            if excluded:
                pii_excluded[t.urn] = excluded
            if included:
                pii_included[t.urn] = included

        candidate_terms = _terms_with_validity_language(t.glossary_term_descriptions)
        if candidate_terms:
            quality_guard_terms[t.urn] = candidate_terms

    summary_lines = ["Generated using real DataHub context:"]
    for t in bundle.tables.values():
        summary_lines.append(f"- {t.name} ({t.platform}): {len(t.columns)} columns")
        if t.owners:
            summary_lines.append(f"  owned by {', '.join(t.owners)}")
        excluded_here = pii_excluded.get(t.urn, [])
        included_here = pii_included.get(t.urn, [])
        if excluded_here:
            summary_lines.append(
                f"  PII columns excluded (verified absent from generated SQL): "
                f"{', '.join(excluded_here)}"
            )
        if included_here:
            summary_lines.append(
                f"  ⚠ PII columns present in generated SQL (verify usage — "
                f"likely a join key): {', '.join(included_here)}"
            )
        guard_terms_here = quality_guard_terms.get(t.urn, [])
        if guard_terms_here:
            guard_in_sql = "guard:" in sql.lower() or "guard clause" in sql.lower()
            status = (
                "guard clause present in SQL (check comments)" if guard_in_sql
                else "no guard-clause comment found in SQL — verify manually"
            )
            summary_lines.append(
                f"  Glossary terms surfaced as validity-rule candidates: "
                f"{', '.join(guard_terms_here)} ({status})"
            )
        if t.structured_properties.get("Data Freshness SLA"):
            summary_lines.append(f"  freshness SLA: {t.structured_properties['Data Freshness SLA']}")

    return GenerationResult(
        sql=sql,
        context_summary="\n".join(summary_lines),
        pii_columns_excluded=pii_excluded,
        pii_columns_included=pii_included,
        quality_guard_terms=quality_guard_terms,
    )