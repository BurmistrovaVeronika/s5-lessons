# quick_setup.py
import psycopg2

conn = psycopg2.connect(
    host="localhost",
    port=15432,
    user="jovyan",
    password="jovyan",
    database="de"
)
cursor = conn.cursor()

# Создаем и заполняем таблицу
cursor.execute("""
    DO $$
    BEGIN
        CREATE TABLE IF NOT EXISTS public.dm_users (
            id SERIAL PRIMARY KEY,
            user_id VARCHAR(255) NOT NULL,
            user_name VARCHAR(255) NOT NULL,
            user_login VARCHAR(255) NOT NULL
        );
        
        TRUNCATE public.dm_users;
        
        INSERT INTO public.dm_users (user_id, user_name, user_login)
        SELECT 
            (object_value::jsonb)->>'_id',
            (object_value::jsonb)->>'name',
            (object_value::jsonb)->>'login'
        FROM stg.ordersystem_users;
    END
    $$;
""")

conn.commit()

cursor.execute("SELECT COUNT(*) FROM public.dm_users")
count = cursor.fetchone()[0]
print(f"✅ Таблица dm_users в базе de содержит {count} записей")

cursor.close()
conn.close()