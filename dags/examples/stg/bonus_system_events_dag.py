from airflow import DAG
from airflow.decorators import dag, task
from datetime import datetime
from airflow.hooks.base import BaseHook
import psycopg2
import json
from psycopg2.extras import RealDictCursor

@dag(
    schedule_interval='0/15 * * * *',
    start_date=datetime(2022, 5, 5),
    catchup=False,
    tags=['sprint5', 'stg', 'events', 'outbox'],
    is_paused_upon_creation=False
)
def sprint5_example_stg_bonus_system_events_dag():
    @task(task_id="events_load")
    def events_load():
        dwh_conn = BaseHook.get_connection("PG_WAREHOUSE_CONNECTION")
        origin_conn = BaseHook.get_connection("PG_ORIGIN_BONUS_SYSTEM_CONNECTION")

        wf_key = "events_loader"
        last_loaded_id = 0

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
                row = cur.fetchone()
                if row and row['workflow_settings']:
                    settings = row['workflow_settings']
                    if isinstance(settings, dict):
                        last_loaded_id = settings.get('last_loaded_id', 0)

        with psycopg2.connect(
            host=origin_conn.host,
            port=origin_conn.port,
            dbname=origin_conn.schema,
            user=origin_conn.login,
            password=origin_conn.password,
            sslmode='require'
        ) as origin_pg:
            with origin_pg.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("""
                    SELECT id, event_ts, event_type, event_value
                    FROM outbox
                    WHERE id > %s
                    ORDER BY id
                """, (last_loaded_id,))
                events = cur.fetchall()

        if not events:
            print("Нет новых событий для загрузки")
            return

        with psycopg2.connect(
            host=dwh_conn.host,
            port=dwh_conn.port,
            dbname=dwh_conn.schema,
            user=dwh_conn.login,
            password=dwh_conn.password
        ) as dwh_pg:
            with dwh_pg.cursor() as cur:
                for event in events:
                    cur.execute("""
                        INSERT INTO stg.bonussystem_events (id, event_ts, event_type, event_value)
                        VALUES (%s, %s, %s, %s)
                    """, (event['id'], event['event_ts'], event['event_type'], event['event_value']))

                max_id = events[-1]['id']
                # Преобразуем словарь в JSON-строку
                settings_json = json.dumps({'last_loaded_id': max_id})
                cur.execute("""
                    INSERT INTO stg.srv_wf_settings (workflow_key, workflow_settings, last_loaded_ts)
                    VALUES (%s, %s, NOW())
                    ON CONFLICT (workflow_key) DO UPDATE SET
                        workflow_settings = EXCLUDED.workflow_settings,
                        last_loaded_ts = EXCLUDED.last_loaded_ts
                """, (wf_key, settings_json))

                dwh_pg.commit()
                print(f"Загружено {len(events)} событий, last_loaded_id = {max_id}")

    events_loader = events_load()
    events_loader

stg_bonus_system_events_dag = sprint5_example_stg_bonus_system_events_dag()
