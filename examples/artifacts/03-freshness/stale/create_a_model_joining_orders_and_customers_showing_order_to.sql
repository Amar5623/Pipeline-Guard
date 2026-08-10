-- Inner join orders and customers on customer_id to calculate order totals per customer
SELECT
    c.customer_class,
    SUM(o.order_total) AS total_order_amount
FROM {{ ref('orders') }} AS o
JOIN {{ ref('customers') }} AS c
    ON o.customer_id = c.customer_id
GROUP BY
    c.customer_id,
    c.customer_class
