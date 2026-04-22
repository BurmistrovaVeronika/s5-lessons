from airflow import DAG
from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.hooks.base import BaseHook
from datetime import datetime
from lib.mongo_connect import MongoConnect
from lib.dict_util import json2str
import psycopg2
from psycopg2.extras import RealDictCursor

@dag(
    schedule_interval='0/15 * * * *',
    start_date=datetime(2022, 5, 5),
    catchup=False,
    tags=['sprint5', 'stg', 'order_system', 'users'],
    is_paused_upon_creation=False
)
def sprint5_example_stg_order_system_users_dag():
    # Параметры для MongoConnect (из переменных Airflow)
    mongo_connect = MongoConnect(
        cert_path=Variable.get("MONGO_DB_CERTIFICATE_PATH"),
        user=Variable.get("MONGO_DB_USER"),
        pw=Variable.get("MONGO_DB_PASSWORD"),
        host=Variable.get("MONGO_DB_HOST"),
        rs=Variable.get("MONGO_DB_REPLICA_SET"),
        auth_db=Variable.get("MONGO_DB_DATABASE_NAME"),
        main_db=Variable.get("MONGO_DB_DATABASE_NAME")
    )

    @task(task_id="users_load")
    def users_load():
        # Подключение к хранилищу (через BaseHook)
        dwh_conn = BaseHook.get_connection("PG_WAREHOUSE_CONNECTION")
        wf_key = "order_system_users_loader"
        limit = 100

        # Загружаем последнюю загруженную метку времени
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
                    FROM stg.srv_wf_settings
                    WHERE workflow_key = %s
                """, (wf_key,))
                row = cur.fetchone()
                if row and row['workflow_settings']:
                    last_loaded_ts = row['workflow_settings'].get('last_loaded_ts')
                    if last_loaded_ts:
                        last_loaded_ts = datetime.fromisoformat(last_loaded_ts)
                else:
                    last_loaded_ts = datetime(2022, 1, 1)

        # Читаем из MongoDB
        from examples.stg.order_system_users_dag.user_reader import UserReader
        user_reader = UserReader(mongo_connect)
        users = user_reader.get_users(last_loaded_ts, limit)

        if not users:
            print("Нет новых пользователей для загрузки")
            return

        # Сохраняем в PostgreSQL
        with psycopg2.connect(
            host=dwh_conn.host,
            port=dwh_conn.port,
            dbname=dwh_conn.schema,
            user=dwh_conn.login,
            password=dwh_conn.password
        ) as pg_conn:
            with pg_conn.cursor() as cur:
                for user in users:
                    cur.execute("""
                        INSERT INTO stg.ordersystem_users (object_id, object_value, update_ts)
                        VALUES (%s, %s, %s)
                        ON CONFLICT (object_id) DO UPDATE SET
                            object_value = EXCLUDED.object_value,
                            update_ts = EXCLUDED.update_ts
                    """, (str(user['_id']), json2str(user), user.get('update_ts', datetime.now())))
                pg_conn.commit()

        # Обновляем настройки
        max_ts = max(u['update_ts'] for u in users)
        with psycopg2.connect(
            host=dwh_conn.host,
            port=dwh_conn.port,
            dbname=dwh_conn.schema,
            user=dwh_conn.login,
            password=dwh_conn.password
        ) as pg_conn:
            with pg_conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO stg.srv_wf_settings (workflow_key, workflow_settings, last_loaded_ts)
                    VALUES (%s, %s, NOW())
                    ON CONFLICT (workflow_key) DO UPDATE SET
                        workflow_settings = EXCLUDED.workflow_settings,
                        last_loaded_ts = EXCLUDED.last_loaded_ts
                """, (wf_key, json2str({'last_loaded_ts': max_ts.isoformat()})))
                pg_conn.commit()

        print(f"Загружено {len(users)} пользователей")

    users_loader = users_load()
    users_loader

stg_order_system_users_dag = sprint5_example_stg_order_system_users_dag()
