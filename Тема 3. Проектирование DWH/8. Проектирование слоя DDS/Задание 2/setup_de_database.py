import psycopg2

PORT = 15432
USER = "jovyan"
PASSWORD = "jovyan"
DATABASE = "de"

print("=" * 60)
print(f"НАСТРОЙКА ТАБЛИЦЫ dm_users В БАЗЕ {DATABASE}")
print("=" * 60)

try:
    conn = psycopg2.connect(
        host="localhost",
        port=PORT,
        user=USER,
        password=PASSWORD,
        database=DATABASE
    )
    cursor = conn.cursor()
    print(f"✅ Подключено к базе {DATABASE}")
    
    # Создаем таблицу
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS public.dm_users (
            id SERIAL PRIMARY KEY,
            user_id VARCHAR(255) NOT NULL,
            user_name VARCHAR(255) NOT NULL,
            user_login VARCHAR(255) NOT NULL
        )
    """)
    print("✅ Таблица dm_users создана/существует")
    
    # Очищаем таблицу
    cursor.execute("TRUNCATE TABLE public.dm_users RESTART IDENTITY")
    print("🗑️ Таблица очищена")
    
    # Проверяем, есть ли данные в stg.ordersystem_users
    cursor.execute("SELECT COUNT(*) FROM stg.ordersystem_users")
    count_stg = cursor.fetchone()[0]
    print(f"📊 В stg.ordersystem_users найдено {count_stg} записей")
    
    if count_stg == 0:
        print("❌ Нет данных в stg.ordersystem_users!")
        exit(1)
    
    # Вставляем данные
    cursor.execute("""
        INSERT INTO public.dm_users (user_id, user_name, user_login)
        SELECT 
            (object_value::jsonb)->>'_id',
            (object_value::jsonb)->>'name',
            (object_value::jsonb)->>'login'
        FROM stg.ordersystem_users
    """)
    
    conn.commit()
    print("💾 Данные вставлены")
    
    # Проверяем результат
    cursor.execute("SELECT COUNT(*) FROM public.dm_users")
    count = cursor.fetchone()[0]
    print(f"\n✅ В таблице public.dm_users: {count} записей")
    
    # Показываем данные
    cursor.execute("SELECT * FROM public.dm_users ORDER BY id")
    print("\n📋 ДАННЫЕ В ТАБЛИЦЕ:")
    for row in cursor.fetchall():
        print(f"  id={row[0]}, user_id={row[1]}, user_name={row[2]}, user_login={row[3]}")
    
    cursor.close()
    conn.close()
    
    print("\n" + "=" * 60)
    print("🎉 ГОТОВО! Теперь запустите: python submit.py")
    print("=" * 60)
    
except Exception as e:
    print(f"❌ Ошибка: {e}")
    print("\nПробуем без пароля...")
    
    try:
        conn = psycopg2.connect(
            host="localhost",
            port=PORT,
            user=USER,
            password="",
            database=DATABASE
        )
        print("✅ Успешно подключились без пароля!")
        cursor = conn.cursor()
        
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS public.dm_users (
                id SERIAL PRIMARY KEY,
                user_id VARCHAR(255) NOT NULL,
                user_name VARCHAR(255) NOT NULL,
                user_login VARCHAR(255) NOT NULL
            )
        """)
        
        cursor.execute("TRUNCATE TABLE public.dm_users RESTART IDENTITY")
        
        cursor.execute("""
            INSERT INTO public.dm_users (user_id, user_name, user_login)
            SELECT 
                (object_value::jsonb)->>'_id',
                (object_value::jsonb)->>'name',
                (object_value::jsonb)->>'login'
            FROM stg.ordersystem_users
        """)
        
        conn.commit()
        
        cursor.execute("SELECT COUNT(*) FROM public.dm_users")
        count = cursor.fetchone()[0]
        print(f"\n✅ В таблице {count} записей")
        
        cursor.close()
        conn.close()
        
    except Exception as e2:
        print(f"❌ И с паролем не получилось: {e2}")