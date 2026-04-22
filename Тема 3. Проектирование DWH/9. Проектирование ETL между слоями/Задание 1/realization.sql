-- Очищаем витрину перед вставкой (опционально, для повторных запусков)
TRUNCATE TABLE cdm.dm_settlement_report;

-- Вставка данных с обновлением при конфликте
INSERT INTO cdm.dm_settlement_report (
    restaurant_id,
    restaurant_name,
    settlement_date,
    orders_count,
    orders_total_sum,
    orders_bonus_payment_sum,
    orders_bonus_granted_sum,
    order_processing_fee,
    restaurant_reward_sum
)
SELECT
    r.id AS restaurant_id,
    r.restaurant_name,
    dt.date AS settlement_date,
    COUNT(DISTINCT o.id) AS orders_count,
    SUM(ps.total_sum) AS orders_total_sum,
    SUM(ps.bonus_payment) AS orders_bonus_payment_sum,
    SUM(ps.bonus_grant) AS orders_bonus_granted_sum,
    SUM(ps.total_sum) * 0.25 AS order_processing_fee,
    SUM(ps.total_sum) - SUM(ps.total_sum) * 0.25 - SUM(ps.bonus_payment) AS restaurant_reward_sum
FROM dds.dm_orders o
JOIN dds.dm_restaurants r ON o.restaurant_id = r.id
JOIN dds.dm_timestamps dt ON o.timestamp_id = dt.id
JOIN dds.fct_product_sales ps ON o.id = ps.order_id
WHERE LOWER(TRIM(o.order_status)) = 'closed'
GROUP BY r.id, r.restaurant_name, dt.date
ON CONFLICT (restaurant_id, settlement_date)
DO UPDATE SET
    orders_count = EXCLUDED.orders_count,
    orders_total_sum = EXCLUDED.orders_total_sum,
    orders_bonus_payment_sum = EXCLUDED.orders_bonus_payment_sum,
    orders_bonus_granted_sum = EXCLUDED.orders_bonus_granted_sum,
    order_processing_fee = EXCLUDED.order_processing_fee,
    restaurant_reward_sum = EXCLUDED.restaurant_reward_sum;