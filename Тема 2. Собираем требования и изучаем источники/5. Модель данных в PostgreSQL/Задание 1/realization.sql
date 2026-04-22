SELECT DISTINCT product->>'product_name' AS product_name
FROM outbox
CROSS JOIN json_array_elements(event_value::json->'product_payments') AS product
WHERE event_type = 'bonus_transaction'
  AND product->>'product_name' IS NOT NULL
ORDER BY product_name;