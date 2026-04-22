# test_submit.py
import psycopg2

# Подключение к postgres на правильном порту
conn = psycopg2.connect(
    host="localhost",
    port=15432,
    user="jovyan",
    password="jovyan",
    database="postgres"
)
cursor = conn.cursor()

cursor.execute("SELECT COUNT(*) FROM public.dm_users")
count = cursor.fetchone()[0]
print(f"Таблица dm_users в postgres содержит {count} записей")

if count == 4:
    print("✅ Данные есть! submit.py должен работать")
else:
    print(f"❌ Ожидалось 4 записи, а получено {count}")

cursor.close()
conn.close()