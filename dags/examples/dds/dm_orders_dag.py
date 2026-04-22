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
    tags=['sprint5', 'dds', 'orders'],
    is_paused_upon_creation=False
)
def sprint5_dds_dm_orders_dag():
    @task(task_id="dm_orders_load")
    def dm_orders_load():
        dwh_conn = BaseHook.get_connection("PG_WAREHOUSE_CONNECTION")
        wf_key = "dds_dm_orders_loader"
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
                    SELECT id, object_value, update_ts
                    FROM stg.ordersystem_orders
                    WHERE id > %s
                    ORDER BY id
                """, (last_loaded_id,))
                orders = cur.fetchall()

        if not orders:
            print("Нет новых заказов для загрузки")
            return

        # 3. Обрабатываем заказы и вставляем в dm_orders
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
                    
                    # Извлекаем данные из JSON
                    order_key = obj.get('_id')
                    order_status = obj.get('final_status', '')
                    restaurant_id_orig = obj.get('restaurant', {}).get('id')
                    user_id_orig = obj.get('user', {}).get('id')
                    date_str = obj.get('date')
                    
                    if not order_key or not restaurant_id_orig or not user_id_orig or not date_str:
                        continue
                    
                    # Находим версию ресторана (актуальную на момент заказа)
                    cur.execute("""
                        SELECT id
                        FROM dds.dm_restaurants
                        WHERE restaurant_id = %s AND active_from <= %s AND active_to > %s
                        ORDER BY active_from DESC
                        LIMIT 1
                    """, (restaurant_id_orig, order['update_ts'], order['update_ts']))
                    restaurant_row = cur.fetchone()
                    if not restaurant_row:
                        print(f"Ресторан {restaurant_id_orig} не найден в dm_restaurants")
                        continue
                    restaurant_pk = restaurant_row[0]
                    
                    # Находим пользователя
                    cur.execute("""
                        SELECT id
                        FROM dds.dm_users
                        WHERE user_id = %s
                    """, (user_id_orig,))
                    user_row = cur.fetchone()
                    if not user_row:
                        print(f"Пользователь {user_id_orig} не найден в dm_users")
                        continue
                    user_pk = user_row[0]
                    
                    # Находим временную метку
                    cur.execute("""
                        SELECT id
                        FROM dds.dm_timestamps
                        WHERE ts = %s
                    """, (date_str,))
                    ts_row = cur.fetchone()
                    if not ts_row:
                        print(f"Временная метка {date_str} не найдена в dm_timestamps")
                        continue
                    ts_pk = ts_row[0]
                    
                    # Вставляем заказ
                    cur.execute("""
                        INSERT INTO dds.dm_orders (order_key, order_status, restaurant_id, timestamp_id, user_id)
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT (order_key) DO UPDATE SET
                            order_status = EXCLUDED.order_status,
                            restaurant_id = EXCLUDED.restaurant_id,
                            timestamp_id = EXCLUDED.timestamp_id,
                            user_id = EXCLUDED.user_id
                    """, (order_key, order_status, restaurant_pk, ts_pk, user_pk))
                    inserted_count += 1
                
                pg_conn.commit()

        print(f"Обработано {len(orders)} заказов, вставлено {inserted_count} заказов в dm_orders")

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

    dm_orders_loader = dm_orders_load()
    dm_orders_loader

dds_dm_orders_dag = sprint5_dds_dm_orders_dag()
