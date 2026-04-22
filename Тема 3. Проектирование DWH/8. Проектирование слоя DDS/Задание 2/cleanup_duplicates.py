# cleanup_duplicates.py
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

# Удаляем таблицу из схемы jovyan
try:
    cursor.execute("DROP TABLE IF EXISTS jovyan.dm_users CASCADE")
    print("✅ Удалена таблица jovyan.dm_users")
except Exception as e:
    print(f"❌ Ошибка при удалении jovyan.dm_users: {e}")

# Удаляем таблицу из схемы de
try:
    cursor.execute("DROP TABLE IF EXISTS de.dm_users CASCADE")
    print("✅ Удалена таблица de.dm_users")
except Exception as e:
    print(f"❌ Ошибка при удалении de.dm_users: {e}")

# Проверяем, что в public осталась
cursor.execute("""
    SELECT COUNT(*) 
    FROM information_schema.tables 
    WHERE table_schema = 'public' 
    AND table_name = 'dm_users'
""")
exists = cursor.fetchone()[0]

if exists:
    print("✅ Таблица public.dm_users существует")
    
    # Проверяем количество строк
    cursor.execute("SELECT COUNT(*) FROM public.dm_users")
    count = cursor.fetchone()[0]
    print(f"📊 Количество строк: {count}")
else:
    print("❌ Таблица public.dm_users не найдена!")

conn.commit()
cursor.close()
conn.close()

print("\n" + "=" * 50)
print("Теперь запустите: python submit.py")
print("=" * 50)