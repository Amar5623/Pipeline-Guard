# Example 1: The Quality-Gate Flip (Healthcare Datapack)

**The core "wow" moment.** Same source tables, same generated SQL. Only the
DAG's runtime behavior changes — and it changes because of a real DataHub tag,
not a flag the user set.

This is a direct answer to the healthcare datapack's own stated challenge:
*catch the case where billing needs to hard-stop but demographics can keep flowing.*

Raw evidence: [`artifacts/01-healthcare/mart_billing/`](./artifacts/01-healthcare/mart_billing/),
[`artifacts/01-healthcare/mart_demographics/`](./artifacts/01-healthcare/mart_demographics/)

---

## Run A — `mart_billing` (tagged `critical`)

**Request:** "create a model of staged patient billing data"

**Command:**
```bash
python -m pipelineguard.cli \
  --tables raw_patients staging_patients \
  --request "create a model of staged patient billing data" \
  --type both --target-table mart_billing --schedule daily \
  --output-dir out/healthcare_billing
```

**DataHub context fetched (real, from `artifacts/01-healthcare/mart_billing/cli_output.log`):**
- `mart_billing` tags: `['critical', 'pipeline_stage']` → CRITICAL (hard halt)
- `raw_patients` [sqlite]: 15 columns, 0 PII columns, owned by `urn:li:corpGroup:clinical_team`
- `staging_patients` [sqlite]: 21 columns, 0 PII columns, same owner
- Glossary terms surfaced as validity-rule candidates: `Billing Amount`, `Admission Date`
  *(the literal DataHub description text for these terms wasn't captured in this run's
  log — only the term names and the resulting guard clauses were. If you want the exact
  quoted definition for the video, pull it live from DataHub's Glossary UI.)*

**Generated SQL (real, confirmed in log):**
```sql
-- No join required; selecting staged patient billing data directly from staging_patients.
SELECT
    admission_type,
    admission_type_clean,
    age,
    billing_amount,
    blood_type,
    blood_type_clean,
    condition_clean,
    date_of_admission,
    discharge_date,
    doctor,
    gender,
    gender_clean,
    hospital,
    insurance_provider,
    medical_condition,
    medication,
    pipeline_status,
    room_number,
    test_results,
    test_results_clean
FROM {{ ref('staging_patients') }}
WHERE
    -- guard: billing_amount must be positive per DataHub glossary term 'Billing Amount'
    CAST(billing_amount AS NUMERIC) > 0
    -- guard: date_of_admission must precede discharge_date per DataHub glossary term 'Admission Date'
    AND date_of_admission < discharge_date
```

**Generated DAG (halt branch, real, confirmed in log):**
```python
def _quality_severity_gate(**context) -> None:
    """
    HARD HALT gate. Target table 'mart_billing' is
    tagged 'critical' in DataHub (tags: ['critical', 'pipeline_stage']).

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
        "PipelineGuard quality gate: target 'mart_billing' "
        "is tagged 'critical' in DataHub. This is a placeholder hard-halt — "
        "wire in a real dbt test or warehouse query here before production use. "
        "See this function's docstring for what is and is not verified."
    )

with DAG(...) as dag:
    dbt_task = BashOperator(task_id="run_dbt_model", ...)
    quality_gate_task = PythonOperator(
        task_id="quality_severity_gate",
        python_callable=_quality_severity_gate,
    )
    quality_gate_task >> dbt_task
```
*(full file at `artifacts/01-healthcare/mart_billing/pipelineguard_create_a_model_of_staged_patient_billing_data.py`)*

**Result:** DAG hard-halts on the quality-check task before dbt runs.

---

## Run B — `mart_demographics` (tagged `pii`, `internal`)

**Request:** same as Run A — only `--target-table` changes.

**Command:**
```bash
python -m pipelineguard.cli \
  --tables raw_patients staging_patients \
  --request "create a model of staged patient billing data" \
  --type both --target-table mart_demographics --schedule daily \
  --output-dir out/healthcare_demographics
```

**DataHub context fetched:** `mart_demographics` tags: `['pii', 'internal', 'pipeline_stage']` — no `critical` tag. Same source tables, same SQL as Run A.

**Generated DAG (warn branch, real, confirmed in log):**
```python
def _quality_severity_gate(**context) -> None:
    """
    WARN-AND-CONTINUE gate. Target table 'mart_demographics'
    is NOT tagged 'critical' in DataHub (tags: ['pii', 'internal', 'pipeline_stage']), so a quality
    issue here logs a warning rather than halting the DAG.
    """
    import logging
    logging.getLogger("airflow.task").warning(
        "PipelineGuard quality gate: target 'mart_demographics' "
        "is not tagged 'critical' in DataHub (tags: ['pii', 'internal', 'pipeline_stage']). Continuing "
        "without halting. Wire in a real dbt test or warehouse query here "
        "before relying on this in production."
    )

with DAG(...) as dag:
    dbt_task = BashOperator(task_id="run_dbt_model", ...)
    quality_gate_task = PythonOperator(
        task_id="quality_severity_gate",
        python_callable=_quality_severity_gate,
    )
    quality_gate_task >> dbt_task
```
*(full file at `artifacts/01-healthcare/mart_demographics/pipelineguard_create_a_model_of_staged_patient_billing_data.py`)*

**Result:** DAG logs a warning and continues to dbt run.

---

## Why this matters (judging rubric)

- **Use of DataHub — meaningful, not just reading:** the *behavior* of generated
  code forks based on a real tag lookup at generation time. This isn't metadata
  decoration in a comment — it changes what code gets produced.
- **Originality:** DataHub's UI can show you the `critical` tag. It does not
  generate a DAG that halts because of it. That synthesis is the product.
- **Real-World Usefulness:** this is exactly the "billing must halt, demographics
  can continue" scenario the healthcare datapack was built to test.

## DataHub write-back confirmation

![Write-back confirmation: agent-generated tag + lineage from raw_patients and staging_patients](./artifacts/01-healthcare/writeback_billing_model.png)

Both Run A and Run B write back to the same DataHub asset (the model name is
derived from the request text, not the target table, so `mart_billing` and
`mart_demographics` both wrote to
`urn:li:dataset:(urn:li:dataPlatform:dbt,pipelineguard.generated.create_a_model_of_staged_patient_billing_data,PROD)`).
Screenshot above confirms the `agent-generated` tag and lineage edges from both
`raw_patients` and `staging_patients` (2 upstream tables).

## Known limitation (stated plainly)

This is a generation-time check against DataHub's current tag state, not a live
runtime data-quality signal — there is no warehouse connection in this project.
