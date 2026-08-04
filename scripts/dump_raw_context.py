"""
Dumps raw, unparsed JSON output from the key MCP tools against a real
table in your local DataHub instance.

Run this FIRST, before trusting anything in context_fetcher.py's field
parsing (fieldPath, glossaryTerms, tags shape, etc.). Paste the output
back so the parsing helpers can be corrected against real payloads
instead of assumed ones.

Usage:
    python scripts/dump_raw_context.py "orders"
"""

from __future__ import annotations

import asyncio
import json
import os
import sys

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client


async def main(table_name: str) -> None:
    server_params = StdioServerParameters(
        command="uvx",
        args=["mcp-server-datahub@latest"],
        env={
            **os.environ,
            "DATAHUB_GMS_URL": os.environ.get("DATAHUB_GMS_URL", "http://localhost:8080"),
            "DATAHUB_GMS_TOKEN": os.environ.get("DATAHUB_GMS_TOKEN", ""),
            "TOOLS_IS_MUTATION_ENABLED": "false",
        },
    )

    async with stdio_client(server_params) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()

            print("\n=== TOOL SCHEMAS (ground truth — no more guessing) ===")
            tools = (await session.list_tools()).tools
            relevant = {"search", "list_schema_fields", "get_entities", "get_lineage", "get_dataset_queries"}
            for t in tools:
                if t.name in relevant:
                    print(f"\n--- {t.name} ---")
                    print(json.dumps(t.inputSchema, indent=2))

            print(f"\n=== search('{table_name}') ===")
            # Param name confirmed via the schema dump above: num_results, not limit.
            search_result = await session.call_tool("search", {"query": table_name, "num_results": 10})
            print(_dump(search_result))

            urns = _dataset_urns(search_result)
            if not urns:
                print("No dataset URN found in search results — stopping here.")
                return

            print(f"\nResolved dataset URNs ({len(urns)} found, using the first):")
            for u in urns:
                print(f"  {u}")
            urn = urns[0]

            print(f"\n=== list_schema_fields('{urn}') ===")
            print(_dump(await session.call_tool("list_schema_fields", {"urn": urn})))

            print(f"\n=== get_entities(['{urn}']) ===")
            print(_dump(await session.call_tool("get_entities", {"urns": [urn]})))

            print(f"\n=== get_lineage('{urn}', upstream=True) ===")
            print(_dump(await session.call_tool(
                "get_lineage", {"urn": urn, "upstream": True, "max_hops": 1}
            )))

            print(f"\n=== get_dataset_queries('{urn}') ===")
            print(_dump(await session.call_tool(
                "get_dataset_queries", {"urn": urn, "count": 5}
            )))


def _dump(result) -> str:
    texts = [getattr(b, "text", "") for b in getattr(result, "content", [])]
    raw = "\n".join(texts)
    try:
        return json.dumps(json.loads(raw), indent=2)
    except json.JSONDecodeError:
        return raw


def _dataset_urns(result) -> list[str]:
    """
    Confirmed real shape (2026-07-15):
    {"searchResults": [{"entity": {"urn": "...", "properties": {"name": "..."}}}]}
    """
    texts = [getattr(b, "text", "") for b in getattr(result, "content", [])]
    raw = "\n".join(texts)
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        return []
    hits = data.get("searchResults", []) if isinstance(data, dict) else []
    urns = []
    for hit in hits:
        entity = hit.get("entity", {}) if isinstance(hit, dict) else {}
        urn = entity.get("urn")
        if urn and ":dataset:" in urn:
            urns.append(urn)
    return urns


if __name__ == "__main__":
    table = sys.argv[1] if len(sys.argv) > 1 else "orders"
    asyncio.run(main(table))