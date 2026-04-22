from airflow import DAG
from airflow.decorators import dag, task
from airflow.models import Variable
from datetime import datetime
from airflow.hooks.base import BaseHook
import psycopg2
from psycopg2.extras import RealDictCursor

@dag(
    schedule_interval='0/15 * * * *',
    start_date=datetime(2022, 5, 5),
    catchup=False,
    tags=['sprint5', 'stg', 'users', 'example'],
    is_paused_upon_creation=False
)
def sprint5_example_stg_bonus_system_users_dag():
    @task(task_id="users_load")
    def users_load():
        # Подключение к хранилищу
        dwh_conn = BaseHook.get_connection("PG_WAREHOUSE_CONNECTION")
        # Подключение к источнику
        origin_conn = BaseHook.get_connection("PG_ORIGIN_BONUS_SYSTEM_CONNECTION")

        wf_key = "users_loader"

        # Читаем настройки из таблицы srv_wf_settings
        with psycopg2.connect(
            host=dwh_conn.host,
            port=dwh_conn.port,
            dbname=dwh_conn.schema,
            user=dwh_conn.login,
            password=dwh_conn.password
        ) as dwh_pg:
            with dwh_pg.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("""
                    SELECT workflow_settings
                    FROM stg.srv_wf_settings
                    WHERE workflow_key = %s
                """, (wf_key,))
                wf_setting = cur.fetchone()

        if wf_setting is None:
            raise Exception(f"Настройки для workflow {wf_key} не найдены")

        # Загружаем данные из источника
        with psycopg2.connect(
            host=origin_conn.host,
            port=origin_conn.port,
            dbname=origin_conn.schema,
            user=origin_conn.login,
            password=origin_conn.password,
            sslmode='require'
        ) as origin_pg:
            with origin_pg.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT id, order_user_id FROM users")
                users = cur.fetchall()

        # Вставляем/обновляем в целевой таблице
        with psycopg2.connect(
            host=dwh_conn.host,
            port=dwh_conn.port,
            dbname=dwh_conn.schema,
            user=dwh_conn.login,
            password=dwh_conn.password
        ) as dwh_pg:
            with dwh_pg.cursor() as cur:
                for user in users:
                    cur.execute("""
                        INSERT INTO stg.bonussystem_users (id, order_user_id)
                        VALUES (%s, %s)
                        ON CONFLICT (id) DO UPDATE SET
                            order_user_id = EXCLUDED.order_user_id
                    """, (user['id'], user['order_user_id']))
                dwh_pg.commit()

    users_loader = users_load()
    users_loader

stg_bonus_system_users_dag = sprint5_example_stg_bonus_system_users_dag()
