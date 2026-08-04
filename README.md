# PipelineGuard

> Metadata-aware code generation for data pipelines — built for the
> [Build with DataHub: The Agent Hackathon](https://datahub.com) (Metadata-Aware
> Code Generation & Development track).

**Status: 🚧 early build — see [Progress](#progress) below.**

## What it does

PipelineGuard is an agent that generates production data pipeline code
(dbt models, Airflow DAGs) grounded in **real** metadata — not
assumptions — by:

1. Reading live schema, lineage, glossary terms, and governance tags
   (PII, ownership, freshness SLAs) for the tables involved, straight
   from DataHub via the [DataHub MCP Server](https://github.com/acryldata/mcp-server-datahub)
2. Generating dbt/Airflow code that respects that context (e.g. never
   `SELECT *` on a table with PII-tagged columns)
3. Writing back to DataHub: tagging the generated asset as
   `agent-generated`, documenting why it was generated, and creating
   the lineage edge from source tables to the new pipeline asset
4. Producing a PR-ready diff plus a short explanation of exactly which
   DataHub context informed the generation

## Why this isn't just "read metadata, template some SQL"

Two things a naive generator can't do without real DataHub context:

- **Governance-aware generation**: if a source column is tagged PII in
  DataHub, the generated model treats it differently (explicit column
  allowlisting, no wildcard selects) — because the agent *saw* the tag,
  it didn't guess.
- **Write-back, not just read**: the DataHub MCP Server currently has
  no lineage-mutation tool, so PipelineGuard combines MCP (for
  tag/description write-back) with the DataHub Python SDK directly
  (for the lineage edge) — documenting exactly which write went through
  which path. (We're also evaluating contributing a lineage-mutation
  tool back to `mcp-server-datahub` — see [Open-source contribution](#open-source-contribution).)

## Architecture

```
   ┌─────────────────┐
   │  User request     │  "join orders and customers into a model"
   └────────┬─────────┘
            │
   ┌────────▼─────────┐     MCP tools: search, list_schema_fields,
   │  Context Fetcher   │◄──  get_entities, get_lineage,
   │  (read-only)       │     get_dataset_queries
   └────────┬─────────┘
            │  ContextBundle (schema, tags, terms, lineage, owners)
   ┌────────▼─────────┐
   │  Code Generator    │  produces dbt SQL / Airflow DAG, grounded
   │                    │  in the fetched context
   └────────┬─────────┘
            │
   ┌────────▼─────────┐     MCP mutation tools: add_tags, update_description
   │  Write-back        │◄──
   │                    │     DataHub Python SDK: lineage.add_lineage()
   └────────┬─────────┘        (no MCP mutation tool for lineage exists)
            │
   ┌────────▼─────────┐
   │  PR-ready diff +   │
   │  explanation       │
   └───────────────────┘
```

## Setup

_(filled in as each piece lands — not yet a full working demo)_

1. Run DataHub locally via the [Quickstart Guide](https://docs.datahub.com/docs/quickstart)
2. Load the sample dataset: `datahub datapack load showcase-ecommerce`
3. `cp .env.example .env` and fill in your local `DATAHUB_GMS_URL` / token
4. `pip install -r requirements.txt`
5. `uvx` must be installed (for running `mcp-server-datahub`)

## Progress

- [x] MCP Server tool inventory confirmed against live session (read: 8 tools, mutation: 12 tools — no lineage-mutation tool)
- [x] Context Fetcher module — read-only, wraps `search` / `list_schema_fields` / `get_entities` / `get_lineage` / `get_dataset_queries`
- [ ] Verify Context Fetcher field parsing against real payload shapes (see `scripts/dump_raw_context.py`)
- [ ] Code Generator module (dbt model generation, grounded in ContextBundle)
- [ ] Write-back module (MCP mutation tools + DataHub SDK lineage emitter)
- [ ] PR-diff / explanation output
- [ ] `examples/` folder with real sample runs
- [ ] Demo video (<3 min)

## License

Apache 2.0 — see [LICENSE](./LICENSE).
