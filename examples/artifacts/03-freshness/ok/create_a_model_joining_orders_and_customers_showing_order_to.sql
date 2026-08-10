-- Joins orders and customers on customer_id to calculate total order values per customer
SELECT
    c.customer_class,
    SUM(o.order_total) AS total_order_amount,
    COUNT(o.order_id) AS total_orders
FROM {{ ref('orders') }} o
JOIN {{ ref('customers') }} c
    ON o.customer_id = c.customer_id
GROUP BY
    c.customer_id,
    c.customer_class
