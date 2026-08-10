-- Joins orders and customers on customer_id to calculate total order value per customer.
SELECT
    c.customer_id,
    SUM(o.order_total) AS total_order_value
FROM {{ ref('orders') }} o
JOIN {{ ref('customers') }} c
    ON o.customer_id = c.customer_id
GROUP BY
    c.customer_id
