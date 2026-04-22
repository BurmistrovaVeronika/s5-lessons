import psycopg2

try:
    conn = psycopg2.connect(
        host='localhost',
        port=5432,
        dbname='de',
        user='jovyan',
        password='jovyan'
    )
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM dm_users")
    count = cur.fetchone()[0]
    print(f"В таблице dm_users записей: {count}")
    cur.close()
    conn.close()
except Exception as e:
    print(f"Ошибка: {e}")