from airflow import DAG
from datetime import datetime, timedelta
from airflow.providers.postgres.operators.postgres import PostgresOperator

default_args = {
    'owner': 'student',
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='bonus_system_ranks_loader',
    schedule_interval='*/15 * * * *',  # раз в 15 минут
    default_args=default_args,
    catchup=False,
    tags=['bonus', 'ranks'],
) as dag:

    load_ranks = PostgresOperator(
        task_id='load_ranks',
        postgres_conn_id='PG_ORIGIN_BONUS_SYSTEM_CONNECTION',
        sql="""
            INSERT INTO stg.bonussystem_ranks (id, name, bonus_percent, min_payment_threshold)
            SELECT id, name, bonus_percent, min_payment_threshold
            FROM ranks
            ON CONFLICT (id) DO UPDATE SET
                name = EXCLUDED.name,
                bonus_percent = EXCLUDED.bonus_percent,
                min_payment_threshold = EXCLUDED.min_payment_threshold;
        """
    )
