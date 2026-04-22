from airflow import DAG
from airflow.decorators import dag, task
from airflow.hooks.base import BaseHook
from datetime import datetime
from lib.dict_util import json2str, str2json
import psycopg2
from psycopg2.extras import RealDictCursor

@dag(
    schedule_interval='0/15 * * * *',
    start_date=datetime(2022, 5, 5),
    catchup=False,
    tags=['sprint5', 'dds', 'fct_product_sales_simple'],
    is_paused_upon_creation=False
)
def sprint5_dds_fct_product_sales_simple_dag():
    @task(task_id="fct_product_sales_load")
    def fct_product_sales_load():
        dwh_conn = BaseHook.get_connection("PG_WAREHOUSE_CONNECTION")
        wf_key = "dds_fct_product_sales_simple_loader"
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
                    
                    order_key = obj.get('_id')
                    if not order_key:
                        continue
                    
                    cur.execute("""
                        SELECT id
                        FROM dds.dm_orders
                        WHERE order_key = %s
                    """, (order_key,))
                    order_row = cur.fetchone()
                    if not order_row:
                        continue
                    order_pk = order_row[0]
                    
                    order_items = obj.get('order_items', [])
                    for item in order_items:
                        product_id_orig = item.get('id')
                        if not product_id_orig:
                            continue
                        
                        cur.execute("""
                            SELECT id
                            FROM dds.dm_products
                            WHERE product_id = %s AND active_from <= %s AND active_to > %s
                            ORDER BY active_from DESC
                            LIMIT 1
                        """, (product_id_orig, order['update_ts'], order['update_ts']))
                        product_row = cur.fetchone()
                        if not product_row:
                            continue
                        product_pk = product_row[0]
                        
                        count = item.get('quantity', 0)
                        price = item.get('price', 0)
                        total_sum = count * price
                        
                        cur.execute("""
                            INSERT INTO dds.fct_product_sales (product_id, order_id, count, price, total_sum, bonus_payment, bonus_grant)
                            VALUES (%s, %s, %s, %s, %s, 0, 0)
                            ON CONFLICT (order_id, product_id) DO NOTHING
                        """, (product_pk, order_pk, count, price, total_sum))
                        inserted_count += 1
                
                pg_conn.commit()

        print(f"Обработано {len(orders)} заказов, вставлено {inserted_count} записей")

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

    fct_product_sales_loader = fct_product_sales_load()
    fct_product_sales_loader

dds_fct_product_sales_simple_dag = sprint5_dds_fct_product_sales_simple_dag()
