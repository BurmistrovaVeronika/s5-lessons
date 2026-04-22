ALTER TABLE cdm.dm_settlement_report
ALTER COLUMN orders_count SET DEFAULT 0,
ALTER COLUMN orders_total_sum SET DEFAULT 0,
ALTER COLUMN orders_bonus_payment_sum SET DEFAULT 0,
ALTER COLUMN orders_bonus_granted_sum SET DEFAULT 0,
ALTER COLUMN order_processing_fee SET DEFAULT 0,
ALTER COLUMN restaurant_reward_sum SET DEFAULT 0;

ALTER TABLE cdm.dm_settlement_report
ADD CONSTRAINT check_orders_count CHECK (orders_count >= 0),
ADD CONSTRAINT check_orders_total_sum CHECK (orders_total_sum >= 0),
ADD CONSTRAINT check_orders_bonus_payment_sum CHECK (orders_bonus_payment_sum >= 0),
ADD CONSTRAINT check_orders_bonus_granted_sum CHECK (orders_bonus_granted_sum >= 0),
ADD CONSTRAINT check_order_processing_fee CHECK (order_processing_fee >= 0),
ADD CONSTRAINT check_restaurant_reward_sum CHECK (restaurant_reward_sum >= 0);