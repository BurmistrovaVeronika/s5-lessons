SELECT
    NOW() AS test_date_time,
    'test_01' AS test_name,
    NOT EXISTS (
        SELECT 1
        FROM public_test.dm_settlement_report_actual a
        FULL OUTER JOIN public_test.dm_settlement_report_expected e
            ON a.restaurant_id = e.restaurant_id
            AND a.settlement_year = e.settlement_year
            AND a.settlement_month = e.settlement_month
        WHERE a.id IS NULL OR e.id IS NULL
    ) AS test_result;