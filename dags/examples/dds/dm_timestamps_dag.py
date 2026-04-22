from airflow import DAG
from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.hooks.base import BaseHook
from datetime import datetime
from lib.dict_util import json2str, str2json
import psycopg2
from psycopg2.extras import RealDictCursor

@dag(
    schedule_interval='0/15 * * * *',
    start_date=datetime(2022, 5, 5),
    catchup=False,
    tags=['sprint5', 'dds', 'timestamps'],
    is_paused_upon_creation=False
)
def sprint5_dds_dm_timestamps_dag():
    @task(task_id="dm_timestamps_load")
    def dm_timestamps_load():
        dwh_conn = BaseHook.get_connection("PG_WAREHOUSE_CONNECTION")
        wf_key = "dds_dm_timestamps_loader"
        last_loaded_id = 0

        # 1. Получаем последний загруженный id
        with psycopg2.connect(
            host=dwh_conn.host,
            port=dwh_conn.port,
            dbname=dwh_conn.schema,
            user=dwh_conn.login,
            password=dwh_conn.password
        ) as pg_conn:
            with pg_conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("""
                    SELECT workflow_settings
                    FROM dds.srv_wf_settings
                    WHERE workflow_key = %s
                """, (wf_key,))
                row = cur.fetchone()
                if row and row['workflow_settings']:
                    last_loaded_id = row['workflow_settings'].get('last_loaded_id', 0)

        # 2. Загружаем заказы из stg.ordersystem_orders
        with psycopg2.connect(
            host=dwh_conn.host,
            port=dwh_conn.port,
            dbname=dwh_conn.schema,
            user=dwh_conn.login,
            password=dwh_conn.password
        ) as pg_conn:
            with pg_conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("""
                    SELECT id, object_value
                    FROM stg.ordersystem_orders
                    WHERE id > %s
                    ORDER BY id
                """, (last_loaded_id,))
                orders = cur.fetchall()

        if not orders:
            print("Нет новых заказов для загрузки")
            return

        # 3. Обрабатываем заказы и вставляем в dm_timestamps
        inserted_count = 0
        with psycopg2.connect(
            host=dwh_conn.host,
            port=dwh_conn.port,
            dbname=dwh_conn.schema,
            user=dwh_conn.login,
            password=dwh_conn.password
        ) as pg_conn:
            with pg_conn.cursor() as cur:
                for order in orders:
                    obj = str2json(order['object_value'])
                    
                    # Проверяем статус заказа (CLOSED или CANCELLED)
                    status = obj.get('final_status', '').upper()
                    if status not in ('CLOSED', 'CANCELLED'):
                        continue
                    
                    # Извлекаем дату из поля date
                    date_str = obj.get('date')
                    if not date_str:
                        continue
                    
                    try:
                        dt = datetime.strptime(date_str, '%Y-%m-%d %H:%M:%S')
                    except Exception as e:
                        print(f"Error parsing date: {date_str}, error: {e}")
                        continue
                    
                    cur.execute("""
                        INSERT INTO dds.dm_timestamps (ts, year, month, day, date, time)
                        VALUES (%s, %s, %s, %s, %s, %s)
                        ON CONFLICT (ts) DO NOTHING
                    """, (
                        dt,
                        dt.year,
                        dt.month,
                        dt.day,
                        dt.date(),
                        dt.time()
                    ))
                    inserted_count += 1
                pg_conn.commit()

        print(f"Обработано {len(orders)} заказов, вставлено {inserted_count} записей в dm_timestamps")

        # 4. Обновляем настройки
        max_id = orders[-1]['id']
        with psycopg2.connect(
            host=dwh_conn.host,
            port=dwh_conn.port,
            dbname=dwh_conn.schema,
            user=dwh_conn.login,
            password=dwh_conn.password
        ) as pg_conn:
            with pg_conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO dds.srv_wf_settings (workflow_key, workflow_settings)
                    VALUES (%s, %s)
                    ON CONFLICT (workflow_key) DO UPDATE SET
                        workflow_settings = EXCLUDED.workflow_settings
                """, (wf_key, json2str({'last_loaded_id': max_id})))
                pg_conn.commit()

    dm_timestamps_loader = dm_timestamps_load()
    dm_timestamps_loader

dds_dm_timestamps_dag = sprint5_dds_dm_timestamps_dag()
