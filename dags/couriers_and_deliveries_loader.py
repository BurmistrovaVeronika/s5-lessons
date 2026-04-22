from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
from airflow.hooks.base import BaseHook
import psycopg2
from psycopg2.extras import execute_values

NICKNAME = "veronique"
COHORT = "13"
API_KEY = "25c27781-8fde-4b30-a22e-524044a7580f"
BASE_URL = "https://d5d04q7d963eapoepsqr.apigw.yandexcloud.net"

HEADERS = {
    "X-Nickname": NICKNAME,
    "X-Cohort": COHORT,
    "X-API-KEY": API_KEY
}

def load_couriers():
    conn = BaseHook.get_connection("PG_WAREHOUSE_CONNECTION")
    pg_conn = psycopg2.connect(
        host=conn.host,
        port=conn.port,
        dbname=conn.schema,
        user=conn.login,
        password=conn.password
    )
    cur = pg_conn.cursor()
    
    offset = 0
    limit = 50
    all_couriers = []
    
    while True:
        url = f"{BASE_URL}/couriers?limit={limit}&offset={offset}&sort_field=id&sort_direction=asc"
        response = requests.get(url, headers=HEADERS)
        response.raise_for_status()
        couriers = response.json()
        if not couriers:
            break
        for c in couriers:
            all_couriers.append((c["_id"], c["name"]))
        if len(couriers) < limit:
            break
        offset += limit
    
    cur.execute("TRUNCATE stg.couriers;")
    insert_sql = "INSERT INTO stg.couriers (courier_id, courier_name) VALUES %s ON CONFLICT (courier_id) DO NOTHING"
    execute_values(cur, insert_sql, all_couriers)
    pg_conn.commit()
    cur.close()
    pg_conn.close()
    print(f"Загружено {len(all_couriers)} курьеров")

def load_deliveries():
    conn = BaseHook.get_connection("PG_WAREHOUSE_CONNECTION")
    pg_conn = psycopg2.connect(
        host=conn.host,
        port=conn.port,
        dbname=conn.schema,
        user=conn.login,
        password=conn.password
    )
    cur = pg_conn.cursor()
    
    from_date = (datetime.now() - timedelta(days=7)).strftime("%Y-%m-%d 00:00:00")
    to_date = datetime.now().strftime("%Y-%m-%d 23:59:59")
    
    offset = 0
    limit = 50
    all_deliveries = []
    
    while True:
        url = f"{BASE_URL}/deliveries?from={from_date}&to={to_date}&limit={limit}&offset={offset}&sort_field=date&sort_direction=asc"
        response = requests.get(url, headers=HEADERS)
        response.raise_for_status()
        deliveries = response.json()
        if not deliveries:
            break
        for d in deliveries:
            all_deliveries.append((
                d["order_id"],
                d["order_ts"],
                d["delivery_id"],
                d["courier_id"],
                d.get("address", ""),
                d["delivery_ts"],
                d.get("rate", 0),
                d.get("tip_sum", 0)
            ))
        if len(deliveries) < limit:
            break
        offset += limit
    
    cur.execute("TRUNCATE stg.deliveries;")
    insert_sql = """
        INSERT INTO stg.deliveries (order_id, order_ts, delivery_id, courier_id, address, delivery_ts, rate, tip_sum) 
        VALUES %s 
        ON CONFLICT (order_id) DO NOTHING
    """
    execute_values(cur, insert_sql, all_deliveries)
    pg_conn.commit()
    cur.close()
    pg_conn.close()
    print(f"Загружено {len(all_deliveries)} доставок")

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
}

with DAG(
    dag_id='couriers_and_deliveries_loader',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    tags=['api', 'couriers', 'deliveries']
) as dag:
    
    load_couriers_task = PythonOperator(
        task_id='load_couriers',
        python_callable=load_couriers
    )
    
    load_deliveries_task = PythonOperator(
        task_id='load_deliveries',
        python_callable=load_deliveries
    )
    
    load_couriers_task >> load_deliveries_task
