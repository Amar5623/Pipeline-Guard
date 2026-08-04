-- Joins orders and CUSTOMERS on customer_id to aggregate the sum of order_total for each unique customer
SELECT
    o.customer_id,
    SUM(o.order_total) AS total_order_amount
FROM orders o
JOIN CUSTOMERS c ON o.customer_id = c.customer_id
GROUP BY o.customer_id
