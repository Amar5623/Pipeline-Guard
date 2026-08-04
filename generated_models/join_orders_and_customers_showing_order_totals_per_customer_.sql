-- Joins orders and CUSTOMERS on customer_id to calculate the total order value for each customer
SELECT
    c.customer_id,
    SUM(o.order_total) AS total_order_value
FROM orders o
JOIN CUSTOMERS c ON o.customer_id = c.customer_id
GROUP BY c.customer_id
