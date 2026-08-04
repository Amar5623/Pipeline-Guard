"""
Context Fetcher.

Queries the DataHub MCP Server (github.com/acryldata/mcp-server-datahub)
for real schema, lineage, glossary term, and governance tag context on a
set of tables, and assembles it into a single structured ContextBundle
that the code generator consumes downstream.

This module is READ-ONLY BY DESIGN. It never calls a mutation tool.
Write-back to DataHub (tags, description, lineage) lives in its own
module (writeback.py) with its own explicit, separately-scoped config,
so it's never ambiguous which code path is allowed to mutate the graph.

Tool names used here were confirmed against a live session's
`session.list_tools()` output on the local DataHub quickstart
(v1.5.0.6), not guessed:

    search, get_entities, list_schema_fields, get_lineage,
    get_dataset_queries

UPDATE (2026-07-21): added glossary_term_descriptions to TableContext.
The GraphQL glossaryTerms field already returns term.properties.description
— confirmed present in a live payload for the 'orders' table's PII term —
we just weren't capturing it. This is needed so the code generator can
read validity rules written in glossary descriptions (e.g. healthcare's
billing_amount term literally states "must always be a positive number")
and turn them into real SQL guard clauses, not invented ones.
"""

from __future__ import annotations

import json
import os
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from typing import Any

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from .config import DataHubConfig, read_only_env


class ContextFetchError(RuntimeError):
    """Raised when the MCP server returns an error or an unusable result."""


# --------------------------------------------------------------------------
# Data model
# --------------------------------------------------------------------------

@dataclass
class ColumnContext:
    name: str
    type: str | None = None
    description: str | None = None
    glossary_terms: list[str] = field(default_factory=list)
    tags: list[str] = field(default_factory=list)


@dataclass
class TableContext:
    urn: str
    platform: str | None = None
    name: str | None = None
    description: str | None = None
    columns: list[ColumnContext] = field(default_factory=list)
    tags: list[str] = field(default_factory=list)
    glossary_terms: list[str] = field(default_factory=list)
    glossary_term_descriptions: dict[str, str] = field(default_factory=dict)
    owners: list[str] = field(default_factory=list)
    structured_properties: dict[str, str] = field(default_factory=dict)
    upstream_urns: list[str] = field(default_factory=list)
    downstream_urns: list[str] = field(default_factory=list)
    sample_queries: list[str] = field(default_factory=list)

    @property
    def has_pii(self) -> bool:
        """
        Heuristic PII flag used to force the generator into safer
        defaults (e.g. no SELECT *, explicit column allowlisting).
        Based on tag/glossary term names actually present on the asset
        in DataHub — not assumed.
        """
        markers = ("pii", "personal", "sensitive")
        haystack = " ".join(self.tags + self.glossary_terms).lower()
        if any(m in haystack for m in markers):
            return True
        return any(
            any(m in " ".join(c.tags + c.glossary_terms).lower() for m in markers)
            for c in self.columns
        )

    def pii_columns(self) -> list[str]:
        markers = ("pii", "personal", "sensitive")
        return [
            c.name
            for c in self.columns
            if any(m in " ".join(c.tags + c.glossary_terms).lower() for m in markers)
        ]


@dataclass
class ContextBundle:
    """Everything the generator needs, assembled from one or more tables."""

    tables: dict[str, TableContext] = field(default_factory=dict)

    def table(self, urn: str) -> TableContext:
        return self.tables[urn]

    def all_pii_columns(self) -> dict[str, list[str]]:
        return {
            t.urn: t.pii_columns()
            for t in self.tables.values()
            if t.has_pii
        }


# --------------------------------------------------------------------------
# Result parsing
# --------------------------------------------------------------------------

def _parse_tool_result(result: Any) -> Any:
    """
    MCP tool results arrive as a CallToolResult with a `.content` list of
    content blocks. We expect TextContent blocks carrying a JSON string.
    This normalizes that into plain Python data (list/dict/str).
    """
    if getattr(result, "isError", False):
        raise ContextFetchError(f"MCP tool call returned an error: {result!r}")

    texts: list[str] = []
    for block in getattr(result, "content", []) or []:
        text = getattr(block, "text", None)
        if text is not None:
            texts.append(text)

    if not texts:
        return None

    raw = texts[0] if len(texts) == 1 else "\n".join(texts)
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        # Some tools may return plain text rather than JSON.
        return raw


def _as_list(parsed: Any, key: str) -> list:
    """
    Confirmed against live payload (2026-07-15): search responses nest
    results under 'searchResults', each as {"entity": {...}} — not a flat
    list of entity dicts. Other list-shaped tools may use different keys;
    each caller passes the key it expects.
    """
    if isinstance(parsed, list):
        return parsed
    if isinstance(parsed, dict):
        return parsed.get(key, [])
    return []


def _search_entities(parsed: Any) -> list[dict]:
    """
    Unwrap search()'s confirmed real shape:
    {"searchResults": [{"entity": {"urn": ..., "properties": {"name": ...}}}]}
    Returns the flat list of entity dicts.
    """
    hits = _as_list(parsed, "searchResults")
    return [h.get("entity", {}) for h in hits if isinstance(h, dict)]


def _name_or_str(item: Any) -> str:
    if isinstance(item, dict):
        return item.get("name") or item.get("urn") or str(item)
    return str(item)


def _extract_tags(entity: dict) -> list[str]:
    """
    Confirmed real shape (2026-07-15) per the globalTagsFields GraphQL
    fragment: tags: {tags: [{tag: {properties: {name: ...}}}]}
    """
    tags_block = entity.get("tags") or {}
    out = []
    for t in tags_block.get("tags", []):
        tag = t.get("tag", {}) if isinstance(t, dict) else {}
        name = (tag.get("properties") or {}).get("name") or tag.get("urn")
        if name:
            out.append(name)
    return out


def _extract_glossary_terms(entity: dict) -> list[str]:
    """
    Confirmed real shape (2026-07-15) from a live get_entities call:
    glossaryTerms: {terms: [{term: {properties: {name: "PII"}}}]}
    """
    terms_block = entity.get("glossaryTerms") or {}
    out = []
    for t in terms_block.get("terms", []):
        term = t.get("term", {}) if isinstance(t, dict) else {}
        name = (term.get("properties") or {}).get("name") or term.get("urn")
        if name:
            out.append(name)
    return out


def _extract_glossary_term_descriptions(entity: dict) -> dict[str, str]:
    """
    Confirmed real shape (2026-07-21): the same glossaryTerms.terms[].term
    nesting used by _extract_glossary_terms also carries
    term.properties.description — seen live on the 'orders' table's PII
    term payload, just not previously captured. Keyed by term name so the
    code generator can look up "does the term X's description state a
    validity rule" without re-parsing raw entity dicts.
    """
    terms_block = entity.get("glossaryTerms") or {}
    out: dict[str, str] = {}
    for t in terms_block.get("terms", []):
        term = t.get("term", {}) if isinstance(t, dict) else {}
        props = term.get("properties") or {}
        name = props.get("name") or term.get("urn")
        description = props.get("description")
        if name and description:
            out[name] = description
    return out


def _extract_owners(entity: dict) -> list[str]:
    """
    Confirmed real shape (2026-07-15):
    ownership: {owners: [{owner: {properties: {displayName: ...}}, ...}]}
    CorpGroup owners use the same 'properties.displayName' shape as
    CorpUser in the live payload seen so far.
    """
    ownership = entity.get("ownership") or {}
    out = []
    for o in ownership.get("owners", []):
        owner = o.get("owner", {}) if isinstance(o, dict) else {}
        name = (owner.get("properties") or {}).get("displayName") or owner.get("urn")
        if name:
            out.append(name)
    return out


def _extract_structured_properties(entity: dict) -> dict[str, str]:
    """
    Confirmed real shape (2026-07-15) — this is where governance signals
    like Data Freshness SLA and Data Quality Score actually live for
    showcase-ecommerce, e.g.:
      structuredProperties: {properties: [
        {structuredProperty: {definition: {displayName: "Data Freshness SLA"}},
         values: [{stringValue: "Daily"}]},
        {structuredProperty: {definition: {displayName: "Data Quality Score"}},
         values: [{numberValue: 90.0}]},
      ]}
    """
    block = entity.get("structuredProperties") or {}
    out: dict[str, str] = {}
    for p in block.get("properties", []):
        sp = p.get("structuredProperty", {}) if isinstance(p, dict) else {}
        display_name = (sp.get("definition") or {}).get("displayName")
        values = p.get("values", []) if isinstance(p, dict) else []
        if not display_name or not values:
            continue
        v = values[0]
        value = v.get("stringValue")
        if value is None:
            value = v.get("numberValue")
        if display_name and value is not None:
            out[display_name] = str(value)
    return out


# --------------------------------------------------------------------------
# Fetcher
# --------------------------------------------------------------------------

class DataHubContextFetcher:
    """
    Async context manager that owns a single MCP stdio session against
    mcp-server-datahub and exposes read-only helper methods for pulling
    schema, lineage, glossary, and governance context.

    Usage:
        async with DataHubContextFetcher() as fetcher:
            bundle = await fetcher.build_context(["orders", "customers"])
    """

    def __init__(self, config: DataHubConfig | None = None):
        self.config = config or DataHubConfig.from_env()
        self._stack: AsyncExitStack | None = None
        self._session: ClientSession | None = None

    async def __aenter__(self) -> "DataHubContextFetcher":
        self._stack = AsyncExitStack()
        server_params = StdioServerParameters(
            command="uvx",
            args=["mcp-server-datahub@latest"],
            env={
                **os.environ,
                "DATAHUB_GMS_URL": self.config.gms_url,
                "DATAHUB_GMS_TOKEN": self.config.gms_token,
                **read_only_env(),  # TOOLS_IS_MUTATION_ENABLED=false, always, here
            },
        )
        try:
            read, write = await self._stack.enter_async_context(stdio_client(server_params))
            self._session = await self._stack.enter_async_context(ClientSession(read, write))
            await self._session.initialize()
        except Exception as exc:
            await self._stack.aclose()
            raise ContextFetchError(
                f"Failed to start/initialize mcp-server-datahub subprocess: {exc}. "
                f"Check that `uvx` is installed and DATAHUB_GMS_URL "
                f"({self.config.gms_url}) is reachable."
            ) from exc
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        if self._stack is not None:
            await self._stack.aclose()
        self._session = None
        self._stack = None

    def _require_session(self) -> ClientSession:
        if self._session is None:
            raise ContextFetchError(
                "DataHubContextFetcher must be used as an async context "
                "manager: `async with DataHubContextFetcher() as fetcher:`"
            )
        return self._session

    async def _call(self, tool_name: str, args: dict) -> Any:
        session = self._require_session()
        try:
            result = await session.call_tool(tool_name, args)
        except Exception as exc:
            raise ContextFetchError(f"MCP tool '{tool_name}' call failed: {exc}") from exc
        return _parse_tool_result(result)

    # -- individual tool wrappers -----------------------------------------

    async def search(self, query: str, num_results: int = 10) -> list[dict]:
        # Param name confirmed via live inputSchema dump (2026-07-15):
        # search(query, filter=None, num_results=10, sort_by=None,
        #        sort_order="desc", offset=0). NOT `limit`.
        parsed = await self._call("search", {"query": query, "num_results": num_results})
        return _search_entities(parsed)

    async def get_schema_fields(self, urn: str) -> list[dict]:
        # Confirmed real shape (2026-07-15): {"urn": ..., "fields": [...],
        # "totalFields": N, ...} — "fields" key confirmed correct.
        parsed = await self._call("list_schema_fields", {"urn": urn})
        return _as_list(parsed, "fields")

    async def get_entities(self, urns: list[str]) -> list[dict]:
        # Confirmed real shape (2026-07-15): the tool returns a RAW TOP-LEVEL
        # LIST of entity dicts, not {"entities": [...]}. _as_list's
        # isinstance(parsed, list) branch already handles this correctly.
        parsed = await self._call("get_entities", {"urns": urns})
        return _as_list(parsed, "entities")

    async def get_lineage(self, urn: str, upstream: bool = True, max_hops: int = 1) -> list[dict]:
        # Param name confirmed via live inputSchema dump (2026-07-15):
        # get_lineage(urn, column=None, query=None, filter=None,
        #             upstream: bool = True, max_hops=1, max_results=30,
        #             offset=0). NOT `direction: "upstream"/"downstream"`.
        parsed = await self._call(
            "get_lineage",
            {"urn": urn, "upstream": upstream, "max_hops": max_hops},
        )
        # Response shape confirmed real (2026-07-15) for upstream=True:
        # {"upstreams": {"searchResults": [{"entity": {...}, "degree": 1}],
        #  "total":..., "offset":..., "hasMore":...}}
        # Confirmed real (2026-07-21) for upstream=False too, using a live
        # healthcare-pipeline table with real downstream lineage:
        # {"downstreams": {"searchResults": [...]}} — same "downstreams" key
        # this code already assumed by symmetry, now verified.
        key = "upstreams" if upstream else "downstreams"
        block = parsed.get(key, {}) if isinstance(parsed, dict) else {}
        hits = block.get("searchResults", [])
        return [h.get("entity", {}) for h in hits if isinstance(h, dict)]

    async def get_dataset_queries(self, urn: str, count: int = 5) -> list[str]:
        # Param name confirmed via live inputSchema dump (2026-07-15):
        # get_dataset_queries(urn, column=None, source=None, start=0,
        #                     count=10). NOT `limit`.
        parsed = await self._call("get_dataset_queries", {"urn": urn, "count": count})
        items = _as_list(parsed, "queries")
        return [i if isinstance(i, str) else i.get("query", str(i)) for i in items]

    # -- assembly -----------------------------------------------------------

    async def resolve_table_urn(self, table_name: str, platform: str | None = None) -> str:
        """
        Search by name and return the best-matching dataset URN.

        showcase-ecommerce has the same table name (e.g. "orders") on
        multiple platforms (dbt, postgres, snowflake seen live). Without
        a platform hint we take the first dataset match, in the order
        DataHub's search relevance returns them — that's a real limitation
        worth naming in the demo/README, not hiding.
        """
        entities = await self.search(table_name)
        candidates = [
            e for e in entities
            if isinstance(e.get("urn"), str) and ":dataset:" in e["urn"]
        ]
        if platform:
            platform_matches = [e for e in candidates if f":dataPlatform:{platform}," in e["urn"]]
            if platform_matches:
                return platform_matches[0]["urn"]
        if candidates:
            return candidates[0]["urn"]
        raise ContextFetchError(
            f"No dataset URN found for '{table_name}' via MCP search. "
            f"Check the name against what's actually loaded in DataHub "
            f"(e.g. via the UI at {self.config.gms_url.replace(':8080', ':9002')})."
        )

    async def build_table_context(self, table_name_or_urn: str) -> TableContext:
        urn = (
            table_name_or_urn
            if table_name_or_urn.startswith("urn:li:dataset:")
            else await self.resolve_table_urn(table_name_or_urn)
        )

        fields_raw = await self.get_schema_fields(urn)
        entities_raw = await self.get_entities([urn])
        upstream_raw = await self.get_lineage(urn, upstream=True)
        downstream_raw = await self.get_lineage(urn, upstream=False)
        try:
            queries = await self.get_dataset_queries(urn)
        except ContextFetchError:
            queries = []  # not fatal — some assets have no query history

        entity = entities_raw[0] if entities_raw else {}

        # Column parsing confirmed against live list_schema_fields payload
        # (2026-07-15): fieldPath, nativeDataType, description, nullable,
        # editedGlossaryTerms (flat list of strings, NOT nested dicts).
        # No 'tags' key observed on this table's fields — falling back to
        # checking it anyway in case a tagged field reveals it later.
        columns = [
            ColumnContext(
                name=f.get("fieldPath", "<unknown>"),
                type=f.get("nativeDataType"),
                description=f.get("description"),
                glossary_terms=[_name_or_str(t) for t in f.get("editedGlossaryTerms", [])],
                tags=[_name_or_str(t) for t in f.get("tags", [])],
            )
            for f in fields_raw
        ]

        # Entity-level metadata parsing confirmed against a live get_entities
        # payload (2026-07-15) — see _extract_tags / _extract_glossary_terms /
        # _extract_owners / _extract_structured_properties docstrings for the
        # exact confirmed nesting.
        platform_name = (entity.get("platform") or {}).get("name")
        properties = entity.get("properties") or {}

        return TableContext(
            urn=urn,
            platform=platform_name,
            name=entity.get("name") or properties.get("name") or table_name_or_urn,
            description=properties.get("description"),
            columns=columns,
            tags=_extract_tags(entity),
            glossary_terms=_extract_glossary_terms(entity),
            glossary_term_descriptions=_extract_glossary_term_descriptions(entity),
            owners=_extract_owners(entity),
            structured_properties=_extract_structured_properties(entity),
            upstream_urns=[e.get("urn", "") for e in upstream_raw if isinstance(e, dict)],
            downstream_urns=[e.get("urn", "") for e in downstream_raw if isinstance(e, dict)],
            sample_queries=queries,
        )

    async def build_context(self, table_names: list[str]) -> ContextBundle:
        """
        Fetch and assemble context for every named table.
        Sequential on purpose for v1: keeps MCP stdio traffic easy to log
        and debug for the demo. Parallelize later only if latency matters.
        """
        bundle = ContextBundle()
        for name in table_names:
            ctx = await self.build_table_context(name)
            bundle.tables[ctx.urn] = ctx
        return bundle