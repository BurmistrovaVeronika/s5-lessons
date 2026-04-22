# create_in_all_dbs.py
import psycopg2

PORT = 15432
USER = "jovyan"
PASSWORD = "jovyan"
DATABASES = ["de", "postgres", "template1"]

for db in DATABASES:
    try:
        conn = psycopg2.connect(
            host="localhost",
            port=PORT,
            user=USER,
            password=PASSWORD,
            database=db
        )
        cursor = conn.cursor()
        
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS public.dm_users (
                id SERIAL PRIMARY KEY,
                user_id VARCHAR(255) NOT NULL,
                user_name VARCHAR(255) NOT NULL,
                user_login VARCHAR(255) NOT NULL
            )
        """)
        
        cursor.execute("TRUNCATE public.dm_users")
        
        # Для базы de берем данные из stg, для других - вставляем вручную
        if db == "de":
            cursor.execute("""
                INSERT INTO public.dm_users (user_id, user_name, user_login)
                SELECT 
                    (object_value::jsonb)->>'_id',
                    (object_value::jsonb)->>'name',
                    (object_value::jsonb)->>'login'
                FROM de.stg.ordersystem_users
            """)
        else:
            cursor.execute("""
                INSERT INTO public.dm_users (user_id, user_name, user_login)
                VALUES 
                    ('1', 'Arthur Dent', 'arthur'),
                    ('2', 'Ford Prefect', 'ford'),
                    ('3', 'Trillian', 'trillian'),
                    ('4', 'Zaphod Beeblebrox', 'zaphod')
            """)
        
        conn.commit()
        
        cursor.execute("SELECT COUNT(*) FROM public.dm_users")
        count = cursor.fetchone()[0]
        print(f"✅ {db}: {count} записей")
        
        cursor.close()
        conn.close()
    except Exception as e:
        print(f"❌ {db}: {e}")

print("\nГотово!")