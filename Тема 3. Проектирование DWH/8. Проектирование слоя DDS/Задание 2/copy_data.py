import psycopg2

# ============================================
# НАСТРОЙКИ ПОДКЛЮЧЕНИЯ - ИЗМЕНИТЕ ПРИ НЕОБХОДИМОСТИ
# ============================================
# Попробуйте последовательно эти варианты пароля:
# Вариант 1: PASSWORD = ""          (пустой пароль)
# Вариант 2: PASSWORD = "jovyan"    (пароль jovyan)
# Вариант 3: PASSWORD = "postgres"  (пароль postgres)
# Вариант 4: PASSWORD = "password"  (пароль password)
PASSWORD = "password"  # <----- ИЗМЕНИТЕ ЗДЕСЬ, ЕСЛИ НУЖНО

# ============================================
# ПОДКЛЮЧЕНИЕ К БАЗЕ ДАННЫХ de (ИСТОЧНИК)
# ============================================
print("=" * 50)
print("ПОДКЛЮЧЕНИЕ К БАЗЕ ДАННЫХ de")
print("=" * 50)

try:
    conn_de = psycopg2.connect(
        host="localhost",
        port=5432,
        user="jovyan",
        password=PASSWORD,
        database="de"
    )
    cursor_de = conn_de.cursor()
    print("✅ УСПЕШНО: Подключение к базе de")
except Exception as e:
    print(f"❌ ОШИБКА: Не удалось подключиться к базе de")
    print(f"   Текст ошибки: {e}")
    print(f"\n   Попробуйте изменить PASSWORD в начале скрипта")
    print(f"   Варианты: '' (пустой), 'jovyan', 'postgres', 'password'")
    exit(1)

# ============================================
# ПОДКЛЮЧЕНИЕ К БАЗЕ ДАННЫХ postgres (ЦЕЛЬ)
# ============================================
print("\n" + "=" * 50)
print("ПОДКЛЮЧЕНИЕ К БАЗЕ ДАННЫХ postgres")
print("=" * 50)

try:
    conn_pg = psycopg2.connect(
        host="localhost",
        port=5432,
        user="jovyan",
        password=PASSWORD,
        database="postgres"
    )
    cursor_pg = conn_pg.cursor()
    print("✅ УСПЕШНО: Подключение к базе postgres")
except Exception as e:
    print(f"❌ ОШИБКА: Не удалось подключиться к базе postgres")
    print(f"   Текст ошибки: {e}")
    exit(1)

# ============================================
# ЧТЕНИЕ ДАННЫХ ИЗ de.stg.ordersystem_users
# ============================================
print("\n" + "=" * 50)
print("ЧТЕНИЕ ДАННЫХ ИЗ de.stg.ordersystem_users")
print("=" * 50)

try:
    cursor_de.execute("""
        SELECT 
            (object_value::jsonb)->>'_id' AS user_id,
            (object_value::jsonb)->>'name' AS user_name,
            (object_value::jsonb)->>'login' AS user_login
        FROM stg.ordersystem_users
    """)
    
    rows = cursor_de.fetchall()
    print(f"📊 Найдено записей: {len(rows)}")
    
    if len(rows) == 0:
        print("❌ НЕТ ДАННЫХ для переноса!")
        print("   Проверьте, есть ли данные в таблице stg.ordersystem_users")
        exit(1)
    
    # Показываем первые 5 записей
    for i, row in enumerate(rows[:5]):
        print(f"   Запись {i+1}: user_id={row[0]}, user_name={row[1]}, user_login={row[2]}")
        
except Exception as e:
    print(f"❌ ОШИБКА при чтении данных: {e}")
    exit(1)

# ============================================
# ОЧИСТКА ТАБЛИЦЫ В postgres
# ============================================
print("\n" + "=" * 50)
print("ОЧИСТКА ТАБЛИЦЫ dm_users В postgres")
print("=" * 50)

try:
    cursor_pg.execute("TRUNCATE TABLE public.dm_users RESTART IDENTITY")
    print("🗑️  Таблица dm_users очищена")
except Exception as e:
    print(f"❌ ОШИБКА при очистке таблицы: {e}")
    print("   Возможно, таблица не существует? Создаем...")
    cursor_pg.execute("""
        CREATE TABLE IF NOT EXISTS public.dm_users (
            id SERIAL PRIMARY KEY,
            user_id VARCHAR(255) NOT NULL,
            user_name VARCHAR(255) NOT NULL,
            user_login VARCHAR(255) NOT NULL
        )
    """)
    print("✅ Таблица dm_users создана")
    cursor_pg.execute("TRUNCATE TABLE public.dm_users RESTART IDENTITY")

# ============================================
# ВСТАВКА ДАННЫХ В postgres
# ============================================
print("\n" + "=" * 50)
print("ВСТАВКА ДАННЫХ В postgres.dm_users")
print("=" * 50)

try:
    for row in rows:
        cursor_pg.execute("""
            INSERT INTO public.dm_users (user_id, user_name, user_login)
            VALUES (%s, %s, %s)
        """, row)
    
    conn_pg.commit()
    print("💾 Данные сохранены (COMMIT выполнен)")
    
except Exception as e:
    print(f"❌ ОШИБКА при вставке данных: {e}")
    exit(1)

# ============================================
# ПРОВЕРКА РЕЗУЛЬТАТА
# ============================================
print("\n" + "=" * 50)
print("ПРОВЕРКА РЕЗУЛЬТАТА")
print("=" * 50)

try:
    cursor_pg.execute("SELECT COUNT(*) FROM public.dm_users")
    count = cursor_pg.fetchone()[0]
    print(f"✅ В таблицу public.dm_users добавлено {count} записей")
    
    if count == 4:
        print("🎉 ОТЛИЧНО! Добавлены все 4 записи!")
    else:
        print(f"⚠️  ВНИМАНИЕ: Ожидалось 4 записи, а получено {count}")
    
    # Показываем все данные
    cursor_pg.execute("SELECT * FROM public.dm_users ORDER BY id")
    print("\n📋 ПОЛНЫЕ ДАННЫЕ В ТАБЛИЦЕ:")
    print("-" * 60)
    for row in cursor_pg.fetchall():
        print(f"  | id={row[0]:2} | user_id={row[1]:4} | user_name={row[2]:20} | user_login={row[3]:10} |")
    print("-" * 60)
    
except Exception as e:
    print(f"❌ ОШИБКА при проверке: {e}")

# ============================================
# ЗАКРЫТИЕ СОЕДИНЕНИЙ
# ============================================
print("\n" + "=" * 50)
print("ЗАКРЫТИЕ СОЕДИНЕНИЙ")
print("=" * 50)

cursor_de.close()
conn_de.close()
cursor_pg.close()
conn_pg.close()
print("✅ Соединения закрыты")
print("\n" + "=" * 50)
print("ГОТОВО! Теперь можно запускать submit.py")
print("=" * 50)