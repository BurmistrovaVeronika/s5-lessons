from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from airflow.hooks.base import BaseHook
import psycopg2

def calculate_courier_ledger():
    """Расчёт витрины cdm.dm_courier_ledger за предыдущий месяц"""
    conn = BaseHook.get_connection("PG_WAREHOUSE_CONNECTION")
    pg_conn = psycopg2.connect(
        host=conn.host,
        port=conn.port,
        dbname=conn.schema,
        user=conn.login,
        password=conn.password
    )
    cur = pg_conn.cursor()
    
    # Очистка витрины за отчётный месяц (предотвращение дублей)
    cur.execute("""
TRUNCATE cdm.dm_courier_ledger;
    """)
    
    # Вставка агрегированных данных
    cur.execute("""
        INSERT INTO cdm.dm_courier_ledger (
            courier_id,
            courier_name,
            settlement_year,
            settlement_month,
            orders_count,
            orders_total_sum,
            rate_avg,
            order_processing_fee,
            courier_order_sum,
            courier_tips_sum,
            courier_reward_sum
        )
        WITH courier_orders AS (
            SELECT
                c.courier_id,
                c.courier_name,
                EXTRACT(YEAR FROM o.order_ts) AS settlement_year,
                EXTRACT(MONTH FROM o.order_ts) AS settlement_month,
                COUNT(DISTINCT o.order_id) AS orders_count,
                SUM(fps.total_sum) AS orders_total_sum,
                AVG(d.rate) AS rate_avg,
                SUM(d.tip_sum) AS total_tips,
                CASE
                    WHEN AVG(d.rate) < 4 THEN GREATEST(SUM(fps.total_sum) * 0.05, 100)
                    WHEN AVG(d.rate) >= 4 AND AVG(d.rate) < 4.5 THEN GREATEST(SUM(fps.total_sum) * 0.07, 150)
                    WHEN AVG(d.rate) >= 4.5 AND AVG(d.rate) < 4.9 THEN GREATEST(SUM(fps.total_sum) * 0.08, 175)
                    WHEN AVG(d.rate) >= 4.9 THEN GREATEST(SUM(fps.total_sum) * 0.10, 200)
                END AS courier_order_sum_raw
            FROM stg.deliveries o
            JOIN dds.dm_couriers c ON c.courier_id = o.courier_id
            JOIN dds.dm_orders dm_o ON dm_o.order_key = o.order_id
            JOIN dds.fct_product_sales fps ON fps.order_id = dm_o.id
            JOIN dds.fct_deliveries d ON d.order_id = dm_o.id AND d.courier_id = c.id
            WHERE o.order_ts >= '2026-04-01' AND o.order_ts < '2026-05-01' -- Фильтр за апрель 2026 (данных за март в API нет, для демонстрации используется апрель)
            GROUP BY c.courier_id, c.courier_name, settlement_year, settlement_month
        )
        SELECT
            courier_id,
            courier_name,
            settlement_year,
            settlement_month,
            orders_count,
            orders_total_sum,
            rate_avg,
            orders_total_sum * 0.25 AS order_processing_fee,
            courier_order_sum_raw AS courier_order_sum,
            total_tips * 0.95 AS courier_tips_sum,
            courier_order_sum_raw + total_tips * 0.95 AS courier_reward_sum
        FROM courier_orders;
    """)
    
    pg_conn.commit()
    cur.close()
    pg_conn.close()
    print("Витрина cdm.dm_courier_ledger обновлена")

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
}

with DAG(
    dag_id='courier_ledger_loader',
    default_args=default_args,
    schedule_interval='0 10 1 * *',  # Запуск 10-го числа каждого месяца
    catchup=False,
    tags=['cdm', 'courier', 'ledger']
) as dag:
    
    update_ledger = PythonOperator(
        task_id='update_courier_ledger',
        python_callable=calculate_courier_ledger
    )
    
    update_ledger
