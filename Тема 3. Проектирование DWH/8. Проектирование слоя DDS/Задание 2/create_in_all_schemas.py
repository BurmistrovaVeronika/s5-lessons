# create_in_all_schemas.py
import psycopg2

PORT = 15432
USER = "jovyan"
PASSWORD = "jovyan"
DATABASE = "de"

conn = psycopg2.connect(
    host="localhost",
    port=PORT,
    user=USER,
    password=PASSWORD,
    database=DATABASE
)
cursor = conn.cursor()

# Создаем таблицу в разных схемах
schemas = ['public', 'jovyan', 'de']

for schema in schemas:
    try:
        # Создаем схему если не существует
        cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        
        # Создаем таблицу
        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS {schema}.dm_users (
                id SERIAL PRIMARY KEY,
                user_id VARCHAR(255) NOT NULL,
                user_name VARCHAR(255) NOT NULL,
                user_login VARCHAR(255) NOT NULL
            )
        """)
        
        # Очищаем
        cursor.execute(f"TRUNCATE {schema}.dm_users RESTART IDENTITY")
        
        # Вставляем данные
        cursor.execute(f"""
            INSERT INTO {schema}.dm_users (user_id, user_name, user_login)
            SELECT 
                (object_value::jsonb)->>'_id',
                (object_value::jsonb)->>'name',
                (object_value::jsonb)->>'login'
            FROM stg.ordersystem_users
        """)
        
        conn.commit()
        
        # Проверяем
        cursor.execute(f"SELECT COUNT(*) FROM {schema}.dm_users")
        count = cursor.fetchone()[0]
        print(f"✅ {schema}.dm_users: {count} записей")
        
    except Exception as e:
        print(f"❌ {schema}: {e}")

cursor.close()
conn.close()

print("\n🎉 Таблицы созданы во всех схемах!")