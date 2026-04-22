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
    tags=['sprint5', 'dds', 'restaurants'],
    is_paused_upon_creation=False
)
def sprint5_dds_dm_restaurants_dag():
    @task(task_id="dm_restaurants_load")
    def dm_restaurants_load():
        dwh_conn = BaseHook.get_connection("PG_WAREHOUSE_CONNECTION")
        wf_key = "dds_dm_restaurants_loader"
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

        # 2. Загружаем данные из stg.ordersystem_restaurants
        with psycopg2.connect(
            host=dwh_conn.host,
            port=dwh_conn.port,
            dbname=dwh_conn.schema,
            user=dwh_conn.login,
            password=dwh_conn.password
        ) as pg_conn:
            with pg_conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("""
                    SELECT id, object_id, object_value, update_ts
                    FROM stg.ordersystem_restaurants
                    WHERE id > %s
                    ORDER BY id
                """, (last_loaded_id,))
                restaurants = cur.fetchall()

        if not restaurants:
            print("Нет новых ресторанов для загрузки")
            return

        # 3. Обрабатываем каждый ресторан (SCD2)
        with psycopg2.connect(
            host=dwh_conn.host,
            port=dwh_conn.port,
            dbname=dwh_conn.schema,
            user=dwh_conn.login,
            password=dwh_conn.password
        ) as pg_conn:
            with pg_conn.cursor() as cur:
                for restaurant in restaurants:
                    obj = str2json(restaurant['object_value'])
                    restaurant_id = obj['_id']
                    restaurant_name = obj['name']
                    active_from = restaurant['update_ts']
                    active_to = datetime(2099, 12, 31)

                    # Закрываем старую запись, если она существует
                    cur.execute("""
                        UPDATE dds.dm_restaurants
                        SET active_to = %s
                        WHERE restaurant_id = %s AND active_to = '2099-12-31 00:00:00'
                    """, (active_from, restaurant_id))

                    # Вставляем новую запись
                    cur.execute("""
                        INSERT INTO dds.dm_restaurants (restaurant_id, restaurant_name, active_from, active_to)
                        VALUES (%s, %s, %s, %s)
                    """, (restaurant_id, restaurant_name, active_from, active_to))
                pg_conn.commit()

        # 4. Обновляем настройки
        max_id = restaurants[-1]['id']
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

        print(f"Загружено {len(restaurants)} ресторанов")

    dm_restaurants_loader = dm_restaurants_load()
    dm_restaurants_loader

dds_dm_restaurants_dag = sprint5_dds_dm_restaurants_dag()
