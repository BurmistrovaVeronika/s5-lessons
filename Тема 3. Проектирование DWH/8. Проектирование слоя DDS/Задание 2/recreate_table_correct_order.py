# recreate_table_correct_order.py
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

# Удаляем старую таблицу
cursor.execute("DROP TABLE IF EXISTS public.dm_users CASCADE")
print("🗑️ Старая таблица удалена")

# Создаем новую с правильным порядком колонок
cursor.execute("""
    CREATE TABLE public.dm_users (
        id SERIAL PRIMARY KEY,
        user_id VARCHAR(255) NOT NULL,
        user_name VARCHAR(255) NOT NULL,
        user_login VARCHAR(255) NOT NULL
    )
""")
print("✅ Таблица создана с правильным порядком колонок")

# Вставляем данные
cursor.execute("""
    INSERT INTO public.dm_users (user_id, user_name, user_login)
    SELECT 
        (object_value::jsonb)->>'_id' AS user_id,
        (object_value::jsonb)->>'name' AS user_name,
        (object_value::jsonb)->>'login' AS user_login
    FROM stg.ordersystem_users
""")
print("💾 Данные вставлены")

conn.commit()

# Проверяем результат
cursor.execute("""
    SELECT 
        column_name,
        ordinal_position
    FROM information_schema.columns
    WHERE table_schema = 'public' 
      AND table_name = 'dm_users'
    ORDER BY ordinal_position
""")

print("\n📋 Порядок колонок в таблице:")
for col in cursor.fetchall():
    print(f"   {col[1]}. {col[0]}")

cursor.execute("SELECT COUNT(*) FROM public.dm_users")
count = cursor.fetchone()[0]
print(f"\n📊 Количество строк: {count}")

cursor.execute("SELECT * FROM public.dm_users")
print("\n📋 Данные:")
for row in cursor.fetchall():
    print(f"   {row}")

cursor.close()
conn.close()

print("\n" + "=" * 50)
print("Теперь запустите: python submit.py")
print("=" * 50)