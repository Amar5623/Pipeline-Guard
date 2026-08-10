# PipelineGuard

**Metadata-grounded dbt/Airflow code generation for DataHub.**
Built for *Build with DataHub: The Agent Hackathon* — Metadata-Aware Code Generation & Development track.

PipelineGuard takes a plain-English request like *"create a model joining orders and customers"*, pulls the **real** schema, lineage, glossary terms, and governance tags (PII, freshness SLAs, ownership, quality scores) for the tables involved straight from DataHub, and generates dbt SQL / Airflow DAG code grounded in that context instead of assumptions. It then **writes back to DataHub** — tagging the new asset as `agent-generated` and linking lineage from source tables — so the graph reflects what it built, not just what it read.

> This project deliberately does **not** overclaim. See [Known Limitations](#known-limitations--honesty-boundaries) before you evaluate it.

---

## Why this exists

LLM-based pipeline generators usually guess at column names, miss PII, and have no idea a table has a Daily freshness SLA — because they have no metadata layer to check against. PipelineGuard closes that gap by making DataHub the source of truth the agent is required to consult before it writes a single line of SQL, and then feeding what it built back into that same graph.

---

## Architecture

```mermaid
flowchart LR
    A["User request:\n'join orders + customers'"] --> B["Context Fetcher\n(read-only MCP session,\nTOOLS_IS_MUTATION_ENABLED=false)"]
    B --> C["ContextBundle:\nschema, tags, glossary terms + descriptions,\nowners, structured properties, lineage"]
    C --> D["Code Generator\n(Gemini: gemini-flash-latest)"]
    C --> E["DAG Generator\n(freshness + quality severity gates)"]
    D --> F["dbt SQL model"]
    E --> G["Airflow DAG (--type dag/both only)"]
    F --> H["Write-back\n(mutation-enabled MCP session,\nTOOLS_IS_MUTATION_ENABLED=true)"]
    H --> H1["ensure_dataset_stub_exists()\n+ ensure Tag entity exists\n(DataHub SDK, idempotent)"]
    H1 --> H2["add_tags: agent-generated\n(MCP, wraps DataHub's batchAddTags)"]
    H1 --> H3["write_lineage()\n(DataHub SDK, source -> generated asset)"]
    H --> I["PR-ready summary\n+ PII safety report"]
```

**Read path** goes entirely through a read-only MCP session (`TOOLS_IS_MUTATION_ENABLED=false`). **Write path** uses a separate, explicitly mutation-enabled MCP session for tagging plus the DataHub Python SDK directly for lineage — kept as two distinct modules (`context_fetcher.py` vs `writeback.py`) on purpose, so mutation capability never accidentally leaks into the read-only path. See [Two write-back gotchas](#two-write-back-gotchas-we-hit-live) for why the write path also has to bootstrap entities before it can tag or link them.

---

## DataHub technologies used

- **DataHub MCP Server** (read session) — `search`, `list_schema_fields`, `get_entities`, `get_lineage` (upstream and downstream), `get_dataset_queries`. Tool names confirmed against a live `session.list_tools()` call on a local quickstart (v1.5.0.6) — not guessed.
- **DataHub MCP Server** (mutation session) — `add_tags`, called with `entity_urns`/`tag_urns` params, confirmed live.
- **DataHub Python SDK** — used directly for two things MCP doesn't currently cover: (1) writing lineage edges (`client.lineage.add_lineage(...)`), and (2) bootstrapping entities via `MetadataChangeProposalWrapper` + `DataHubGraph.emit` before either write-back step runs.
- **DataHub OSS / Core Platform** — local Quickstart instance (tested against v1.5.0.6), loaded with the fiction-retail and healthcare datapacks.

---

## Setup

> A few commands below are marked `# placeholder` — they weren't captured verbatim anywhere in this project's own files, so fill them in from your actual setup notes rather than trusting a guess here.

### 1. Bring up DataHub locally

Follow the [DataHub Quickstart Guide](https://docs.datahub.com/docs/quickstart) to get a local instance running (this project was built and tested against **v1.5.0.6**), then load:

- **fiction-retail** datapack — clean-schema baseline demo (Examples 2 & 3)
- **healthcare** datapack — has planted data-quality issues that the quality-severity gate is specifically built to catch (Example 1)

```bash
# placeholder — the exact datapack-load command isn't captured in this
# project's files; use whatever command you actually ran locally.
```

### 2. Install PipelineGuard

Requires **Python ≥3.10** and **`uvx`** installed (`mcp-server-datahub` is run as a subprocess via `uvx mcp-server-datahub@latest` — not vendored into this repo).

```bash
git clone <YOUR_REPO_URL>
cd pipelineguard
pip install -r requirements.txt
# or: pip install -e .
```

`requirements.txt` includes a few dependencies that are transitive requirements of the DataHub SDK's `column_lineage="auto_fuzzy"` lineage-parsing feature specifically (`sqlparse`, `sqlglot`, `patchy`) — see [Troubleshooting](#troubleshooting) if you see a `ModuleNotFoundError` mid-run despite installing requirements.txt.

### 3. Configure credentials

```bash
cp .env.example .env
```

```env
DATAHUB_GMS_URL=http://localhost:8080
DATAHUB_GMS_TOKEN=local-dev-placeholder   # local quickstart doesn't enforce auth; a real deployment needs a real PAT here
LLM_PROVIDER=gemini
GEMINI_API_KEY=                            # your Gemini API key
```

`.env` is gitignored. No credentials are hardcoded anywhere in the codebase — `DataHubConfig.from_env()` raises a clear `ConfigError` if `DATAHUB_GMS_URL` is missing, rather than silently defaulting.

### 4. Run it

```bash
python -m pipelineguard.cli \
  --tables orders customers \
  --request "join orders and customers, order totals per customer" \
  --output-dir ./generated_models
```

**Run as a module from the repo root — not `python cli.py` directly.** Running the file directly from inside the package breaks on relative imports; this was hit and fixed during testing.

### CLI flags (all confirmed from `cli.py`)

| Flag | Default | Purpose |
|---|---|---|
| `--tables` (required) | — | Table names to pull real context for |
| `--request` (required) | — | Natural-language description of the transformation |
| `--output-dir` | `./generated_models` | Where generated `.sql` / `.py` file(s) are written |
| `--model-name` | derived from `--request` | Override the generated model's file/URN name |
| `--type` | `dbt` | `dbt` (SQL only), `dag` (SQL + Airflow DAG), or `both` (identical to `dag` — a current CLI quirk, not a bug) |
| `--schedule` | `daily` | One of `hourly`, `every_6h`, `daily`, `weekly` — only used with `--type dag/both` |
| `--target-table` | none | An existing DataHub table whose real tags drive the quality-severity gate (`critical` → hard halt, else → warn). No tag lookup, no gate, if omitted |
| `--dbt-project-dir` | `/path/to/your/dbt/project` (placeholder) | Path to your dbt project on the Airflow worker — PipelineGuard has no DataHub-sourced value for this, you must supply the real path |
| `--dag-warn-only` | off | If set, a schedule/SLA mismatch is noted in the DAG's docstring/PR summary only, instead of raising `AirflowException` at DAG parse/run time |
| `--skip-writeback` | off | Generate the model but skip writing tags/lineage to DataHub (dry run) |

---

## What it produces

Every run: a generated dbt SQL file (and, with `--type dag/both`, an Airflow DAG file), a PII safety report (which PII columns exist upstream vs. which actually made it into the output), and a PR-ready terminal summary explaining which DataHub context drove each decision. See [`examples/`](./examples) for full real logs, generated code, and DataHub write-back screenshots — this README summarizes, it doesn't repeat.

### Example 1 — the flagship differentiator: healthcare quality-gate flip

Same source tables (`raw_patients`, `staging_patients`), same request ("create a model of staged patient billing data"), only `--target-table` differs — and the DataHub-driven output differs accordingly:

| | `mart_billing` | `mart_demographics` |
|---|---|---|
| DataHub tags | `critical`, `pipeline_stage` | `pii`, `internal`, `pipeline_stage` |
| Severity | CRITICAL | not critical |
| Generated DAG behavior | **HARD HALT** — `_quality_severity_gate` raises `AirflowException` before `dbt_task` runs | **WARN-AND-CONTINUE** — logs a warning, `dbt_task` still runs |

Same generated SQL both times, with glossary-grounded guard clauses:

```sql
WHERE
    -- guard: billing_amount must be positive per DataHub glossary term 'Billing Amount'
    CAST(billing_amount AS NUMERIC) > 0
    -- guard: date_of_admission must precede discharge_date per DataHub glossary term 'Admission Date'
    AND date_of_admission < discharge_date
```

Both runs write back to the same DataHub asset — the model name is derived from the **request text**, not `--target-table`, so both land on `urn:li:dataset:(urn:li:dataPlatform:dbt,pipelineguard.generated.create_a_model_of_staged_patient_billing_data,PROD)`. Confirmed via screenshot: `agent-generated` tag applied, lineage edges from both `raw_patients` and `staging_patients`.

### Example 2 — fiction-retail dbt join, with PII safety report

`orders` (dbt platform, 15 columns, 3 PII columns, owner "Data Platform Team, Ian Chen", Daily SLA) joined with `CUSTOMERS` (snowflake platform, 22 columns, 9 PII columns, Daily SLA):

```sql
-- Joining orders and customers on customer_id to aggregate total order value per customer
SELECT
    c.customer_id,
    SUM(o.order_total) AS total_order_amount
FROM {{ ref('orders') }} o
JOIN {{ ref('customers') }} c
    ON o.customer_id = c.customer_id
GROUP BY
    c.customer_id
```

PII safety report confirmed on the actual run: none of the tagged PII columns on either table (billing/delivery address IDs, email, phone, address lines, name, DOB) made it into the output. `customer_id` is used only as a join key and is explicitly flagged for human review, since DataHub tags it PII too — the agent reasons about *how* a flagged column is used rather than blindly excluding or allowing it.

Write-back confirmed: `agent-generated` tag applied (MCP `add_tags`) + lineage edges from `orders`/`CUSTOMERS` (DataHub SDK) → `urn:li:dataset:(urn:li:dataPlatform:dbt,pipelineguard.generated.join_orders_and_customers_order_totals_per_customer,PROD)`.

### Example 3 — freshness SLA check, all three directions

Same request/tables, schedule varied:

| `--schedule` | Result |
|---|---|
| `hourly` | `too_frequent=['orders', 'CUSTOMERS']` → hard-halt |
| `daily` | OK, no check task added |
| `weekly` | `stale=['orders', 'CUSTOMERS']` → hard-halt |

The `weekly` case is the one that originally shipped broken — see below.

---

## Two write-back gotchas we hit live

Both are stated here because "never guess, verify live, fix real bugs" is the actual discipline this project was built with — not because a working demo needs bug stories.

**1. The freshness check only compared one direction.** It caught a DAG scheduled *more often* than its SLA guaranteed (wasteful) but silently passed the opposite, more dangerous case: a DAG scheduled *less often* than the SLA (e.g. weekly against a Daily SLA), which quietly serves stale data instead of failing loudly. Caught during example-collection, fixed the same day in `dag_generator.py`'s `check_freshness_alignment()`, and re-verified live across all three directions above.

**2. DataHub's `add_tags` mutation does not auto-create the target entity.** The first live write-back attempt against a freshly-generated model URN failed with `BAD_REQUEST "Entity does not exist"` — an earlier version of this codebase assumed DataHub would stub an entity into existence on first write, and it doesn't. The same is true for the `agent-generated` Tag entity itself on a fresh DataHub instance: the very first tag write-back fails with `"Urn does not exist"` until the Tag entity has been created at least once. Fixed with two idempotent bootstrap calls (`ensure_dataset_stub_exists()`, `_ensure_agent_generated_tag_exists()`) run before every write-back, using the stable `MetadataChangeProposalWrapper` + `DataHubGraph.emit` pattern — safe to call every time since DataHub upserts on the same URN rather than erroring on re-creation.

---

## Known limitations / honesty boundaries

- The DAG-level checks are **generation-time policy gates** evaluated against DataHub context already fetched — **not live runtime/warehouse checks**. No warehouse credentials are configured, and no reliable live signal is exposed via MCP/GraphQL in this environment.
- Neither DAG check writes anything new back to DataHub (no DataFlow/DataJob entity created) — a deliberate scope cut, since that write surface wasn't verified during the hackathon window.
- DAG syntax is validated via `ast.parse`, not a real Airflow install (dev environment resource constraints).
- `resolve_table_urn()`-style name resolution has a known multi-platform name collision edge case — e.g. a table name existing on both Snowflake and another platform can be ambiguous.
- `--type dag` and `--type both` currently do exactly the same thing — a CLI surface quirk, not a functional bug.
- Lineage write-back goes through the DataHub Python SDK rather than MCP, because MCP doesn't currently expose a verified write tool for lineage edges — see [Open-Source Contribution](#open-source-contribution-planned).

---

## Troubleshooting

- **`ImportError` running `python cli.py` directly** — run as a module from the repo root: `python -m pipelineguard.cli ...`.
- **`BAD_REQUEST "Entity does not exist"` or `"Urn does not exist"` on write-back** — expected on a fresh DataHub instance before the bootstrap calls run; if you see this after that fix, check that `ensure_dataset_stub_exists()` / `_ensure_agent_generated_tag_exists()` are actually being called before `add_tags`/`write_lineage`.
- **`ModuleNotFoundError` during a lineage write** — `column_lineage="auto_fuzzy"` lazily imports several optional parsing libraries (`sqlparse`, `sqlglot`, `patchy` confirmed so far); they surface one at a time rather than all upfront. `pip install <missing-module> --break-system-packages` and retry.
- **Table name resolves to the wrong platform** — if a name exists on multiple platforms (e.g. `CUSTOMERS`), disambiguate explicitly.

---

## Repo structure

```
src/pipelineguard/
  cli.py               # fetch -> generate -> write files -> write-back -> PR summary
  context_fetcher.py   # read-only MCP session
  code_generator.py    # grounded dbt SQL generation via Gemini
  dag_generator.py     # freshness + quality severity gates
  writeback.py          # mutation MCP session (add_tags) + DataHub SDK (lineage, entity bootstrap)
  config.py             # env-based config, no hardcoded credentials
  llm_gemini.py         # Gemini adapter (gemini-flash-latest)
scripts/
  dump_raw_context.py   # dev tool: inspect raw MCP payload shapes
  smoke_test_context.py # dev tool: quick context-fetch sanity check
examples/                # real CLI logs, generated SQL/DAG, write-back screenshots
generated_models/        # sample output from real runs
.env.example
pyproject.toml
requirements.txt
LICENSE                  # Apache 2.0
```

## Open-source contribution (planned)

While building the write-back path, we found no MCP tool in the official [`mcp-server-datahub`](https://github.com/acryldata/mcp-server-datahub) repo for writing lineage — which is why lineage write-back here goes through the raw DataHub SDK instead of MCP. We'd like to contribute an `add_lineage`-style MCP write tool upstream after the hackathon. Not part of this submission's scope; noted here for transparency.

## License

Apache 2.0 — see [`LICENSE`](./LICENSE).

---

*Built for Build with DataHub: The Agent Hackathon, Metadata-Aware Code Generation & Development track.*
