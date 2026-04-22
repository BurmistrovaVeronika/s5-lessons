import psycopg2

try:
    conn = psycopg2.connect(
        host="localhost",
        port=15432,
        user="jovyan",
        password="jovyan",
        database="de"
    )
    cursor = conn.cursor()
    print("✅ Подключение успешно")
    
    # Проверяем существование таблицы
    cursor.execute("""
        SELECT EXISTS (
            SELECT 1 
            FROM information_schema.tables 
            WHERE table_schema = 'public' 
            AND table_name = 'dm_users'
        )
    """)
    exists = cursor.fetchone()[0]
    print(f"📊 Таблица dm_users существует: {exists}")
    
    if exists:
        cursor.execute("""
            SELECT column_name, data_type, is_nullable
            FROM information_schema.columns 
            WHERE table_schema = 'public' 
            AND table_name = 'dm_users'
            ORDER BY ordinal_position
        """)
        print("\n📋 Колонки в таблице:")
        for col in cursor.fetchall():
            print(f"   - {col[0]}: {col[1]} (nullable: {col[2]})")
        
        cursor.execute("SELECT COUNT(*) FROM public.dm_users")
        count = cursor.fetchone()[0]
        print(f"\n📈 Количество строк: {count}")
        
        if count > 0:
            cursor.execute("SELECT * FROM public.dm_users")
            print("\n📊 Данные:")
            for row in cursor.fetchall():
                print(f"   {row}")
    else:
        print("\n❌ Таблица не найдена! Создайте её с помощью SQL:")
        print("""
        CREATE TABLE public.dm_users (
            id SERIAL PRIMARY KEY,
            user_id VARCHAR(255) NOT NULL,
            user_name VARCHAR(255) NOT NULL,
            user_login VARCHAR(255) NOT NULL
        );
        
        INSERT INTO public.dm_users (user_id, user_name, user_login)
        VALUES 
            ('1', 'Arthur Dent', 'arthur'),
            ('2', 'Ford Prefect', 'ford'),
            ('3', 'Trillian', 'trillian'),
            ('4', 'Zaphod Beeblebrox', 'zaphod');
        """)
    
    cursor.close()
    conn.close()
    
except Exception as e:
    print(f"❌ Ошибка: {e}")