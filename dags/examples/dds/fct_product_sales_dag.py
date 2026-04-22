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
    tags=['sprint5', 'dds', 'fct_product_sales'],
    is_paused_upon_creation=False
)
def sprint5_dds_fct_product_sales_dag():
    @task(task_id="fct_product_sales_load")
    def fct_product_sales_load():
        dwh_conn = BaseHook.get_connection("PG_WAREHOUSE_CONNECTION")
        wf_key = "fact_product_events_raw_to_dds_workflow"
        last_loaded_id = -1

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
                    last_loaded_id = row['workflow_settings'].get('last_loaded_event_id', -1)

        with psycopg2.connect(
            host=dwh_conn.host,
            port=dwh_conn.port,
            dbname=dwh_conn.schema,
            user=dwh_conn.login,
            password=dwh_conn.password
        ) as pg_conn:
            with pg_conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("""
                    SELECT id, event_value
                    FROM stg.bonussystem_events
                    WHERE id > %s AND event_type = 'bonus_transaction'
                    ORDER BY id
                """, (last_loaded_id,))
                events = cur.fetchall()

        if not events:
            print("Нет новых бонусных событий для загрузки")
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
                for event in events:
                    obj = str2json(event['event_value'])
                    order_id = obj.get('order_id')
                    if not order_id:
                        continue

                    cur.execute("SELECT id FROM dds.dm_orders WHERE order_key = %s", (order_id,))
                    order_row = cur.fetchone()
                    if not order_row:
                        continue
                    order_pk = order_row[0]

                    product_payments = obj.get('product_payments', [])
                    for pp in product_payments:
                        product_id_orig = pp.get('product_id')
                        if not product_id_orig:
                            continue

                        cur.execute("""
                            SELECT id FROM dds.dm_products
                            WHERE product_id = %s AND active_to = '2099-12-31 00:00:00'
                        """, (product_id_orig,))
                        product_row = cur.fetchone()
                        if not product_row:
                            continue
                        product_pk = product_row[0]

                        count = pp.get('quantity', 0)
                        price = pp.get('price', 0)
                        total_sum = pp.get('product_cost', 0)
                        bonus_payment = pp.get('bonus_payment', 0)
                        bonus_grant = pp.get('bonus_grant', 0)

                        cur.execute("""
                            INSERT INTO dds.fct_product_sales (order_id, product_id, count, price, total_sum, bonus_payment, bonus_grant)
                            VALUES (%s, %s, %s, %s, %s, %s, %s)
                            ON CONFLICT (order_id, product_id) DO NOTHING
                        """, (order_pk, product_pk, count, price, total_sum, bonus_payment, bonus_grant))
                        inserted_count += 1

                pg_conn.commit()

        print(f"Обработано {len(events)} событий, вставлено {inserted_count} записей")

        max_id = events[-1]['id']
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
                """, (wf_key, json2str({'last_loaded_event_id': max_id})))
                pg_conn.commit()

    fct_product_sales_load()

dds_fct_product_sales_dag = sprint5_dds_fct_product_sales_dag()
