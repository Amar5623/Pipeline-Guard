# Example 2: Fiction-Retail dbt Join (Baseline, with PII Safety Report)

The baseline case: a straightforward transformation request grounded in real
schema/lineage/PII-tag context, ending in a verified write-back to DataHub —
plus a real PII safety report the agent generates about its own output.

Raw evidence: [`artifacts/02-retail-join/`](./artifacts/02-retail-join/)

**Request:** "join orders and customers, order totals per customer"

**Command:**
```bash
python -m pipelineguard.cli \
  --tables orders CUSTOMERS \
  --request "join orders and customers, order totals per customer" \
  --type dbt --output-dir out/retail_join
```

**DataHub context fetched (real, from `artifacts/02-retail-join/cli_output.log`):**
- `orders` [dbt platform]: 15 columns, 3 PII columns, owned by "Data Platform Team, Ian Chen", freshness SLA = Daily
- `CUSTOMERS` [snowflake platform]: 22 columns, 9 PII columns, freshness SLA = Daily

**Generated SQL (real, confirmed in log):**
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

**PII safety report (real, run-verified — this is the differentiator worth
featuring, not just a nice-to-have):**
- Confirmed **ABSENT** from generated SQL (DataHub tags these PII, they do
  not appear in the output): `billing_address_id`, `delivery_address_id`
  (orders); `cust_email`, `phone_number`, `address_line1`, `address_line2`,
  `address_line3`, `cust_first_name`, `cust_last_name`, `dob` (customers)
- Flagged **present** as a join key, not an exposed output column:
  `customer_id` on both tables — DataHub tags this PII too, and PipelineGuard
  explicitly surfaces it as a warning for human review rather than silently
  allowing or silently blocking it. The agent isn't just excluding PII
  blindly — it's reasoning about *how* a flagged column is being used.

**Write-back confirmation:**
- `mark_as_agent_generated()` → `agent-generated` tag applied via MCP `batchAddTags`
- `write_lineage()` → lineage edges from `orders`, `CUSTOMERS` → new asset
- DataHub asset URN: `urn:li:dataset:(urn:li:dataPlatform:dbt,pipelineguard.generated.join_orders_and_customers_order_totals_per_customer,PROD)`

![Write-back confirmation: agent-generated tag + lineage from ORDERS and CUSTOMERS](./artifacts/02-retail-join/writeback_retail_join_model.png)

## Why this matters (judging rubric)

- **Use of DataHub — write-back:** two real writes (tag + lineage edge), not
  just a read.
- **Technical Execution:** generated SQL is real, runnable dbt — not pseudocode.
- **Real-World Usefulness:** the PII safety report is the kind of thing a real
  data engineer would actually want in a PR description before merging
  agent-generated SQL touching customer data.
