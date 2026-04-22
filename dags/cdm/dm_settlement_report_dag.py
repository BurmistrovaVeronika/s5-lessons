from airflow import DAG
from airflow.decorators import dag, task
from airflow.hooks.base import BaseHook
from datetime import datetime
import psycopg2
from psycopg2.extras import RealDictCursor

@dag(
    schedule_interval='0 0 1 * *',
    start_date=datetime(2022, 5, 5),
    catchup=False,
    tags=['sprint5', 'cdm', 'settlement'],
    is_paused_upon_creation=False
)
def cdm_settlement_report_dag():
    @task(task_id="settlement_report_load")
    def settlement_report_load():
        dwh_conn = BaseHook.get_connection("PG_WAREHOUSE_CONNECTION")

        with psycopg2.connect(
            host=dwh_conn.host,
            port=dwh_conn.port,
            dbname=dwh_conn.schema,
            user=dwh_conn.login,
            password=dwh_conn.password
        ) as pg_conn:
            with pg_conn.cursor() as cur:
                cur.execute("""
                    DELETE FROM cdm.dm_settlement_report
                    WHERE settlement_date = DATE_TRUNC('month', NOW() - INTERVAL '1 month')::date;
                """)

                cur.execute("""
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
                        dr.restaurant_id,
                        dr.restaurant_name,
                        DATE_TRUNC('month', dt.date)::date AS settlement_date,
                        COUNT(DISTINCT o.id) AS orders_count,
                        SUM(fps.total_sum) AS orders_total_sum,
                        SUM(fps.bonus_payment) AS orders_bonus_payment_sum,
                        SUM(fps.bonus_grant) AS orders_bonus_granted_sum,
                        SUM(fps.total_sum) * 0.25 AS order_processing_fee,
                        SUM(fps.total_sum) - SUM(fps.bonus_payment) - SUM(fps.total_sum) * 0.25 AS restaurant_reward_sum
                    FROM dds.fct_product_sales fps
                    JOIN dds.dm_orders o ON fps.order_id = o.id
                    JOIN dds.dm_restaurants dr ON o.restaurant_id = dr.id
                    JOIN dds.dm_timestamps dt ON o.timestamp_id = dt.id
                    WHERE o.order_status = 'CLOSED'
                      AND dt.date >= DATE_TRUNC('month', NOW() - INTERVAL '1 month')
                      AND dt.date < DATE_TRUNC('month', NOW())
                    GROUP BY dr.restaurant_id, dr.restaurant_name, DATE_TRUNC('month', dt.date);
                """)
                pg_conn.commit()

        print("Витрина dm_settlement_report обновлена")

    settlement_report_load()

cdm_settlement_report_dag = cdm_settlement_report_dag()
