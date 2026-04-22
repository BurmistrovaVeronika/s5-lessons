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
    tags=['sprint5', 'dds', 'products'],
    is_paused_upon_creation=False
)
def sprint5_dds_dm_products_dag():
    @task(task_id="dm_products_load")
    def dm_products_load():
        dwh_conn = BaseHook.get_connection("PG_WAREHOUSE_CONNECTION")
        wf_key = "dds_dm_products_loader"
        last_loaded_id = 0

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
                    
                    restaurant_id_orig = obj.get('restaurant', {}).get('id')
                    if not restaurant_id_orig:
                        continue
                    
                    # Получаем числовой id из dm_restaurants
                    cur.execute("""
                        SELECT id
                        FROM dds.dm_restaurants
                        WHERE restaurant_id = %s AND active_to = '2099-12-31 00:00:00'
                    """, (restaurant_id_orig,))
                    restaurant_row = cur.fetchone()
                    if not restaurant_row:
                        continue
                    restaurant_pk = restaurant_row[0]
                    
                    order_items = obj.get('order_items', [])
                    for item in order_items:
                        product_id = item.get('id')
                        product_name = item.get('name')
                        product_price = item.get('price')
                        
                        if not product_id:
                            continue
                        
                        active_from = order['update_ts']
                        active_to = datetime(2099, 12, 31)
                        
                        cur.execute("""
                            SELECT id
                            FROM dds.dm_products
                            WHERE product_id = %s AND restaurant_id = %s AND active_to = '2099-12-31 00:00:00'
                        """, (product_id, restaurant_pk))
                        existing = cur.fetchone()
                        
                        if existing:
                            cur.execute("""
                                UPDATE dds.dm_products
                                SET active_to = %s
                                WHERE product_id = %s AND restaurant_id = %s AND active_to = '2099-12-31 00:00:00'
                            """, (active_from, product_id, restaurant_pk))
                        
                        cur.execute("""
                            INSERT INTO dds.dm_products (product_id, product_name, product_price, restaurant_id, active_from, active_to)
                            VALUES (%s, %s, %s, %s, %s, %s)
                        """, (product_id, product_name, product_price, restaurant_pk, active_from, active_to))
                        inserted_count += 1
                
                pg_conn.commit()

        print(f"Обработано {len(orders)} заказов, вставлено {inserted_count} продуктов")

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

    dm_products_loader = dm_products_load()
    dm_products_loader

dds_dm_products_dag = sprint5_dds_dm_products_dag()
