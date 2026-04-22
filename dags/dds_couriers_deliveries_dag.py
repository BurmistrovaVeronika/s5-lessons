from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from airflow.hooks.base import BaseHook
import psycopg2
from psycopg2.extras import execute_values

def update_dm_couriers():
    """Обновление справочника курьеров в DDS из STG"""
    conn = BaseHook.get_connection("PG_WAREHOUSE_CONNECTION")
    pg_conn = psycopg2.connect(
        host=conn.host,
        port=conn.port,
        dbname=conn.schema,
        user=conn.login,
        password=conn.password
    )
    cur = pg_conn.cursor()
    
    # Вставка новых курьеров или обновление имён существующих
    cur.execute("""
        INSERT INTO dds.dm_couriers (courier_id, courier_name)
        SELECT courier_id, courier_name FROM stg.couriers
        ON CONFLICT (courier_id) DO UPDATE SET
            courier_name = EXCLUDED.courier_name
    """)
    pg_conn.commit()
    cur.close()
    pg_conn.close()
    print("Справочник курьеров обновлён")

def update_fct_deliveries():
    """Загрузка доставок из STG в DDS с преобразованием идентификаторов"""
    conn = BaseHook.get_connection("PG_WAREHOUSE_CONNECTION")
    pg_conn = psycopg2.connect(
        host=conn.host,
        port=conn.port,
        dbname=conn.schema,
        user=conn.login,
        password=conn.password
    )
    cur = pg_conn.cursor()
    
    # Вставка доставок с заменой строковых order_id и courier_id на числовые id из DDS
    cur.execute("""
        INSERT INTO dds.fct_deliveries (order_id, courier_id, delivery_ts, rate, tip_sum)
        SELECT 
            o.id AS order_id,
            c.id AS courier_id,
            d.delivery_ts,
            d.rate,
            d.tip_sum
        FROM stg.deliveries d
        JOIN dds.dm_orders o ON o.order_key = d.order_id
        JOIN dds.dm_couriers c ON c.courier_id = d.courier_id
        ON CONFLICT (order_id) DO NOTHING
    """)
    pg_conn.commit()
    cur.close()
    pg_conn.close()
    print("Таблица фактов доставок обновлена")

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
}

with DAG(
    dag_id='dds_couriers_deliveries_loader',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    tags=['dds', 'couriers', 'deliveries']
) as dag:
    
    update_couriers = PythonOperator(
        task_id='update_dm_couriers',
        python_callable=update_dm_couriers
    )
    
    update_deliveries = PythonOperator(
        task_id='update_fct_deliveries',
        python_callable=update_fct_deliveries
    )
    
    update_couriers >> update_deliveries
