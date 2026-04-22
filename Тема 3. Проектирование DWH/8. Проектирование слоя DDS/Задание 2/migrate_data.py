import psycopg2

PASSWORD = "jovyan"  

# Подключение к базе de (источник)
try:
    conn_de = psycopg2.connect(
        host="localhost",
        port=5432,
        user="jovyan",
        password=PASSWORD,
        database="de"
    )
    cursor_de = conn_de.cursor()
    print("✅ Подключение к базе de успешно")
except Exception as e:
    print(f"❌ Ошибка подключения к de: {e}")
    exit(1)

# Подключение к базе postgres (цель)
try:
    conn_pg = psycopg2.connect(
        host="localhost",
        port=5432,
        user="jovyan",
        password=PASSWORD,
        database="postgres"
    )
    cursor_pg = conn_pg.cursor()
    print("✅ Подключение к базе postgres успешно")
except Exception as e:
    print(f"❌ Ошибка подключения к postgres: {e}")
    exit(1)

# Получаем данные из de.stg.ordersystem_users
cursor_de.execute("""
    SELECT 
        (object_value::jsonb)->>'_id' AS user_id,
        (object_value::jsonb)->>'name' AS user_name,
        (object_value::jsonb)->>'login' AS user_login
    FROM stg.ordersystem_users
""")

rows = cursor_de.fetchall()
print(f"\n📊 Найдено {len(rows)} записей в de.stg.ordersystem_users")

if len(rows) == 0:
    print("❌ Нет данных для переноса!")
    exit(1)

# Очищаем таблицу в postgres
cursor_pg.execute("TRUNCATE TABLE public.dm_users RESTART IDENTITY")
print("🗑️  Таблица dm_users очищена")

# Вставляем данные в postgres
for row in rows:
    cursor_pg.execute("""
        INSERT INTO public.dm_users (user_id, user_name, user_login)
        VALUES (%s, %s, %s)
    """, row)

# Фиксируем изменения
conn_pg.commit()
print("💾 Данные сохранены")

# Проверяем результат
cursor_pg.execute("SELECT COUNT(*) FROM public.dm_users")
count = cursor_pg.fetchone()[0]
print(f"\n✅ В таблицу public.dm_users в базе postgres добавлено {count} записей")

# Показываем данные
cursor_pg.execute("SELECT * FROM public.dm_users")
print("\n📋 Данные в таблице:")
for row in cursor_pg.fetchall():
    print(f"  id={row[0]}, user_id={row[1]}, user_name={row[2]}, user_login={row[3]}")

# Закрываем соединения
cursor_de.close()
conn_de.close()
cursor_pg.close()
conn_pg.close()