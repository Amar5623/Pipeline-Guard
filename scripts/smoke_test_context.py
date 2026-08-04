"""
End-to-end smoke test: exercises DataHubContextFetcher.build_context()
exactly as the Code Generator will call it — not individual tool calls,
but the assembled, parsed TableContext/ContextBundle.

Usage:
    python scripts/smoke_test_context.py orders customers
"""

from __future__ import annotations

import asyncio
import sys

from pipelineguard.context_fetcher import DataHubContextFetcher


async def main(table_names: list[str]) -> None:
    async with DataHubContextFetcher() as fetcher:
        bundle = await fetcher.build_context(table_names)

    for urn, table in bundle.tables.items():
        print(f"\n{'=' * 70}")
        print(f"TABLE: {table.name}  ({table.platform})")
        print(f"URN: {urn}")
        print(f"{'=' * 70}")
        print(f"Description: {table.description}")
        print(f"Owners: {table.owners}")
        print(f"Tags: {table.tags}")
        print(f"Glossary terms: {table.glossary_terms}")
        print(f"Structured properties: {table.structured_properties}")
        print(f"Upstream URNs: {table.upstream_urns}")
        print(f"Downstream URNs: {table.downstream_urns}")
        print(f"Sample queries: {len(table.sample_queries)} found")
        print(f"\nColumns ({len(table.columns)}):")
        for col in table.columns:
            pii_flag = " [PII]" if any(
                "pii" in t.lower() for t in col.tags + col.glossary_terms
            ) else ""
            print(f"  - {col.name} ({col.type}){pii_flag}: {col.description}")

        print(f"\nhas_pii: {table.has_pii}")
        if table.has_pii:
            print(f"pii_columns: {table.pii_columns()}")

    print(f"\n{'=' * 70}")
    print(f"all_pii_columns across bundle: {bundle.all_pii_columns()}")


if __name__ == "__main__":
    tables = sys.argv[1:] or ["orders"]
    asyncio.run(main(tables))