"""
PipelineGuard CLI.

The single end-to-end flow the whole project is built around:

    1. Fetch real schema/lineage/governance context for the named
       tables from DataHub (Context Fetcher, read-only MCP).
    2. Generate a dbt SQL model grounded in that context (Gemini),
       including real SQL guard clauses when a glossary term's
       description states a validity rule.
    3. Write the generated model to disk.
    4. Write back to DataHub: tag the new asset as agent-generated
       (MCP mutation) and link lineage from sources to it (SDK).
    5. Print a PR-ready summary: the diff, the explanation of what
       DataHub context informed the generation, and what was written
       back.

Optionally (--type dag or --type both):
    6. Generate a real Airflow DAG that runs the dbt model, gated by
       two independent generation-time checks built from real DataHub
       context:
         - freshness/schedule check (DataHub 'Data Freshness SLA')
         - quality severity gate (--target-table's real DataHub tags:
           'critical' -> hard halt, else -> warn-and-continue). This
           implements the healthcare dataset's own stated scenario:
           "halt billing but let demographics continue."
    Both checks make no new DataHub write calls, and are explicitly
    scoped as generation-time policy gates, not live data checks — see
    dag_generator.py's module docstring.

Usage:
    python -m pipelineguard.cli \\
        --tables orders customers \\
        --request "create a model joining orders and customers, showing order totals per customer" \\
        --output-dir ./generated_models

    python -m pipelineguard.cli \\
        --tables raw_patients staging_patients \\
        --request "create a model of staged patient billing records" \\
        --type both --schedule daily --target-table mart_billing
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

from dotenv import load_dotenv

from .code_generator import generate_dbt_model
from .config import ConfigError, DataHubConfig
from .context_fetcher import ContextFetchError, DataHubContextFetcher
from .dag_generator import (
    DagGenerationError,
    SCHEDULE_PRESETS,
    build_quality_gate,
    generate_airflow_dag,
)
from .llm_gemini import GeminiClient, GeminiClientError
from .writeback import (
    DataHubWriteBack,
    WriteBackError,
    build_generated_asset_urn,
    ensure_dataset_stub_exists,
    slugify_model_name,
    write_lineage,
)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate a DataHub-grounded dbt model (and optionally an "
                     "Airflow DAG) and document it back to DataHub."
    )
    parser.add_argument(
        "--tables", nargs="+", required=True,
        help="Table names to pull real context for, e.g. --tables orders customers",
    )
    parser.add_argument(
        "--request", required=True,
        help="What to generate, e.g. 'join orders and customers, order totals per customer'",
    )
    parser.add_argument(
        "--output-dir", default="./generated_models",
        help="Where to write the generated .sql (and .py DAG) file(s) (default: ./generated_models)",
    )
    parser.add_argument(
        "--model-name", default=None,
        help="Override the generated model's file/URN name (default: derived from --request)",
    )
    parser.add_argument(
        "--skip-writeback", action="store_true",
        help="Generate the model but skip writing tags/lineage back to DataHub (dry run)",
    )
    parser.add_argument(
        "--type", choices=["dbt", "dag", "both"], default="dbt",
        help="What to generate: 'dbt' (default, unchanged behavior), 'dag' "
             "(dbt model + Airflow DAG), or 'both' (same as 'dag').",
    )
    parser.add_argument(
        "--schedule", choices=list(SCHEDULE_PRESETS), default="daily",
        help="DAG schedule preset, only used with --type dag/both (default: daily).",
    )
    parser.add_argument(
        "--dbt-project-dir", default="/path/to/your/dbt/project",
        help="Path to your dbt project on the Airflow worker, only used with "
             "--type dag/both. PipelineGuard has no DataHub-sourced value for "
             "this — you must supply the real path (default is a placeholder).",
    )
    parser.add_argument(
        "--dag-warn-only", action="store_true",
        help="If set, a DAG schedule/SLA mismatch is noted in the DAG's "
             "docstring and PR summary only — it does NOT raise at DAG run "
             "time. Default behavior raises AirflowException on mismatch.",
    )
    parser.add_argument(
        "--target-table", default=None,
        help="Name of an existing downstream DataHub table whose real tags "
             "determine the generated DAG's quality-severity gate behavior "
             "('critical' tag -> hard halt, else -> warn-and-continue). Only "
             "used with --type dag/both. If omitted, no quality gate is added.",
    )
    return parser.parse_args(argv)


async def run(args: argparse.Namespace) -> int:
    try:
        config = DataHubConfig.from_env()
    except ConfigError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return 1

    model_name = args.model_name or slugify_model_name(args.request)
    target_urn = build_generated_asset_urn(model_name)
    want_dag = args.type in ("dag", "both")

    # --- Step 1: fetch real context ---------------------------------------
    print(f"[1/4] Fetching real DataHub context for: {', '.join(args.tables)}")
    try:
        async with DataHubContextFetcher(config) as fetcher:
            bundle = await fetcher.build_context(args.tables)

            quality_gate = None
            if want_dag and args.target_table:
                print(f"      Fetching real DataHub tags for target table: {args.target_table}")
                try:
                    target_ctx = await fetcher.build_table_context(args.target_table)
                    quality_gate = build_quality_gate(
                        target_table_name=target_ctx.name or args.target_table,
                        target_table_urn=target_ctx.urn,
                        target_tags=target_ctx.tags,
                    )
                    severity = "CRITICAL (hard halt)" if quality_gate.is_critical else "non-critical (warn only)"
                    print(f"      - {args.target_table} tags: {target_ctx.tags or '(none)'} -> {severity}")
                except ContextFetchError as exc:
                    print(f"      ! Could not fetch --target-table '{args.target_table}': {exc}", file=sys.stderr)
                    print(f"      ! Continuing without a quality gate.", file=sys.stderr)
    except ContextFetchError as exc:
        print(f"Context Fetcher failed: {exc}", file=sys.stderr)
        return 1

    if not bundle.tables:
        print("No table context was found — check the table names against DataHub.", file=sys.stderr)
        return 1

    for t in bundle.tables.values():
        pii_note = f" ({len(t.pii_columns())} PII columns)" if t.has_pii else ""
        print(f"      - {t.name} [{t.platform}]: {len(t.columns)} columns{pii_note}")

    # --- Step 2: generate --------------------------------------------------
    print(f"\n[2/4] Generating dbt model via Gemini...")
    try:
        llm_client = GeminiClient()
    except GeminiClientError as exc:
        print(f"Gemini client error: {exc}", file=sys.stderr)
        return 1

    result = generate_dbt_model(bundle, args.request, llm_client)

    # --- Step 2b: generate DAG (additive, unchanged if --type dbt) --------
    dag_result = None
    if want_dag:
        print(f"      Generating Airflow DAG (schedule: {args.schedule})...")
        try:
            dag_result = generate_airflow_dag(
                bundle=bundle,
                request=args.request,
                model_name=model_name,
                schedule_key=args.schedule,
                dbt_project_dir=args.dbt_project_dir,
                warn_only=args.dag_warn_only,
                quality_gate=quality_gate,
            )
        except DagGenerationError as exc:
            print(f"DAG generation failed: {exc}", file=sys.stderr)
            return 1

    # --- Step 3: write the model file(s) ------------------------------------
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    model_path = output_dir / f"{model_name}.sql"
    model_path.write_text(result.sql + "\n")
    print(f"\n[3/4] Wrote generated model to: {model_path}")

    dag_path = None
    if dag_result is not None:
        dag_path = output_dir / dag_result.dag_file_name
        dag_path.write_text(dag_result.dag_code)
        print(f"      Wrote generated DAG to: {dag_path}")

    # --- Step 4: write back to DataHub -------------------------------------
    # Unchanged from the dbt-only flow: only the dbt model asset is tagged
    # and lineage-linked. The DAG file is NOT written back to DataHub as an
    # entity.
    if args.skip_writeback:
        print("\n[4/4] --skip-writeback set — not writing tags/lineage to DataHub.")
    else:
        print(f"\n[4/4] Writing back to DataHub (target asset: {target_urn})")

        stub_ok = True
        try:
            ensure_dataset_stub_exists(
                target_urn, model_name, config.gms_url, config.gms_token
            )
            print("      - Ensured target asset exists in DataHub (stub entity)")
        except WriteBackError as exc:
            stub_ok = False
            print(f"      ! Could not create target asset stub: {exc}", file=sys.stderr)
            print(
                "      ! Skipping tag/lineage write-back — both require the "
                "target entity to exist first.",
                file=sys.stderr,
            )

        if stub_ok:
            try:
                async with DataHubWriteBack(config) as wb:
                    await wb.mark_as_agent_generated(target_urn)
                print("      - Tagged as agent-generated (via MCP add_tags)")
            except WriteBackError as exc:
                print(f"      ! Tag write-back failed: {exc}", file=sys.stderr)

            source_urns = list(bundle.tables.keys())
            try:
                write_lineage(
                    source_urns=source_urns,
                    target_urn=target_urn,
                    transformation_text=result.sql,
                    gms_url=config.gms_url,
                    gms_token=config.gms_token,
                )
                print(f"      - Lineage linked from {len(source_urns)} source table(s) (via DataHub SDK)")
            except WriteBackError as exc:
                print(f"      ! Lineage write-back failed: {exc}", file=sys.stderr)

    # --- PR-ready summary ----------------------------------------------------
    print("\n" + "=" * 70)
    print("PR-READY SUMMARY")
    print("=" * 70)
    print(f"\nNew file: {model_path}")
    print("-" * 70)
    print(result.sql)
    print("-" * 70)
    print(f"\n{result.context_summary}")
    if result.pii_columns_excluded:
        print("\nPII SAFETY: columns verified ABSENT from the generated SQL "
              "(DataHub tags them PII, they do not appear in the output):")
        for urn, cols in result.pii_columns_excluded.items():
            print(f"  - {urn.split(',')[1] if ',' in urn else urn}: {', '.join(cols)}")
    if result.pii_columns_included:
        print("\n⚠ PII SAFETY WARNING: columns DataHub tags PII that ARE present "
              "in the generated SQL (verify these are join keys, not exposed "
              "output columns, before merging this PR):")
        for urn, cols in result.pii_columns_included.items():
            print(f"  - {urn.split(',')[1] if ',' in urn else urn}: {', '.join(cols)}")
    if result.quality_guard_terms:
        print("\nQUALITY GUARD CLAUSES: glossary terms surfaced as validity-rule "
              "candidates (verify the generated SQL actually added a guard "
              "clause for each — check for '-- guard:' comments):")
        for urn, terms in result.quality_guard_terms.items():
            print(f"  - {urn.split(',')[1] if ',' in urn else urn}: {', '.join(terms)}")
    print(f"\nDataHub asset URN: {target_urn}")

    if dag_result is not None:
        print("\n" + "-" * 70)
        print(f"New file: {dag_path}")
        print("-" * 70)
        print(dag_result.dag_code)
        print("-" * 70)
        print(f"\n{dag_result.summary}")
        print(
            "\nNOTE: this DAG is not written back to DataHub as a DataFlow/"
            "DataJob entity in this version — only the dbt model above is "
            "tagged + lineage-linked. Both the freshness check and quality "
            "gate above are generation-time comparisons against real DataHub "
            "data, not live runtime checks."
        )

    print("=" * 70)

    return 0


def main() -> None:
    load_dotenv()
    args = parse_args()
    exit_code = asyncio.run(run(args))
    sys.exit(exit_code)


if __name__ == "__main__":
    main()