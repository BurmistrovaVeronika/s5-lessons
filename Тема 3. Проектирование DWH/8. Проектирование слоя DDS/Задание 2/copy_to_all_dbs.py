# copy_to_all_dbs.py
import psycopg2

PORT = 15432
USER = "jovyan"
PASSWORD = "jovyan"

# Данные для копирования
data = [
    (1, "Arthur Dent", "arthur"),
    (2, "Ford Prefect", "ford"),
    (3, "Trillian", "trillian"),
    (4, "Zaphod Beeblebrox", "zaphod"),
]

databases = ["postgres", "de", "dds"]

for db in databases:
    try:
        conn = psycopg2.connect(
            host="localhost",
            port=PORT,
            user=USER,
            password=PASSWORD,
            database=db
        )
        cursor = conn.cursor()
        
        # Создаем таблицу
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS public.dm_users (
                id SERIAL PRIMARY KEY,
                user_id VARCHAR(255) NOT NULL,
                user_name VARCHAR(255) NOT NULL,
                user_login VARCHAR(255) NOT NULL
            )
        """)
        
        # Очищаем
        cursor.execute("TRUNCATE TABLE public.dm_users RESTART IDENTITY")
        
        # Вставляем
        for user_id, user_name, user_login in data:
            cursor.execute("""
                INSERT INTO public.dm_users (user_id, user_name, user_login)
                VALUES (%s, %s, %s)
            """, (str(user_id), user_name, user_login))
        
        conn.commit()
        
        # Проверяем
        cursor.execute("SELECT COUNT(*) FROM public.dm_users")
        count = cursor.fetchone()[0]
        print(f"✅ {db}: {count} записей")
        
        cursor.close()
        conn.close()
    except Exception as e:
        print(f"❌ {db}: {e}")

print("\nГотово! Данные скопированы во все базы")