import psycopg2

PORT = 15432
USER = "jovyan"
PASSWORD = "jovyan"

# Проверяем разные базы данных
databases = ["de", "postgres", "template1"]

print("=" * 80)
print("ПРОВЕРКА ВСЕХ БАЗ ДАННЫХ")
print("=" * 80)

for db in databases:
    print(f"\n--- БАЗА ДАННЫХ: {db} ---")
    try:
        conn = psycopg2.connect(
            host="localhost",
            port=PORT,
            user=USER,
            password=PASSWORD,
            database=db
        )
        cursor = conn.cursor()
        
        # Проверяем таблицу в разных схемах
        schemas = ["public", "jovyan", "de"]
        
        for schema in schemas:
            try:
                # Проверяем существование таблицы
                cursor.execute(f"""
                    SELECT EXISTS (
                        SELECT 1 
                        FROM information_schema.tables 
                        WHERE table_schema = '{schema}' 
                        AND table_name = 'dm_users'
                    )
                """)
                table_exists = cursor.fetchone()[0]
                
                if table_exists:
                    # Получаем структуру
                    cursor.execute(f"""
                        SELECT 
                            column_name,
                            data_type,
                            is_nullable,
                            ordinal_position
                        FROM information_schema.columns
                        WHERE table_schema = '{schema}' 
                        AND table_name = 'dm_users'
                        ORDER BY ordinal_position
                    """)
                    columns = cursor.fetchall()
                    
                    # Получаем количество строк
                    cursor.execute(f"SELECT COUNT(*) FROM {schema}.dm_users")
                    count = cursor.fetchone()[0]
                    
                    print(f"  ✅ {schema}.dm_users: {count} строк, колонок: {len(columns)}")
                    
                    # Выводим первые 2 колонки для проверки
                    if columns:
                        print(f"     Колонки: {', '.join([c[0] for c in columns[:3]])}...")
                else:
                    print(f"  ❌ {schema}.dm_users: таблица не найдена")
                    
            except Exception as e:
                print(f"  ❌ {schema}: {str(e)[:50]}")
        
        cursor.close()
        conn.close()
        
    except Exception as e:
        print(f"  ❌ Ошибка подключения: {e}")

print("\n" + "=" * 80)
print("ПРОВЕРКА ТОГО, ЧТО ВИДИТ SUBMIT.PY")
print("=" * 80)

# Имитируем запрос, который может делать submit.py
try:
    conn = psycopg2.connect(
        host="localhost",
        port=PORT,
        user=USER,
        password=PASSWORD,
        database="de"
    )
    cursor = conn.cursor()
    
    # Точный запрос, который ожидает submit.py
    query = """
        SELECT 
            'dm_users' as table_name,
            column_name,
            data_type,
            is_nullable,
            character_maximum_length,
            numeric_precision,
            numeric_scale
        FROM information_schema.columns
        WHERE table_name = 'dm_users'
        ORDER BY ordinal_position
    """
    
    cursor.execute(query)
    result = cursor.fetchall()
    
    if len(result) == 0:
        print("❌ Запрос не вернул результатов!")
        print("   Возможно, нужно указать table_schema = 'public'")
        
        # Пробуем с указанием схемы
        query2 = """
            SELECT 
                'dm_users' as table_name,
                column_name,
                data_type,
                is_nullable,
                character_maximum_length,
                numeric_precision,
                numeric_scale
            FROM information_schema.columns
            WHERE table_schema = 'public'
              AND table_name = 'dm_users'
            ORDER BY ordinal_position
        """
        cursor.execute(query2)
        result2 = cursor.fetchall()
        
        if len(result2) > 0:
            print(f"✅ С указанием схемы public найдено {len(result2)} колонок:")
            for row in result2:
                print(f"   {row}")
        else:
            print("❌ И с указанием схемы public ничего не найдено")
    else:
        print(f"✅ Найдено {len(result)} колонок:")
        for row in result:
            print(f"   {row}")
    
    cursor.close()
    conn.close()
    
except Exception as e:
    print(f"Ошибка: {e}")

print("\n" + "=" * 80)
print("ПРОВЕРКА ПОДКЛЮЧЕНИЯ ЧЕРЕЗ localhost:3002")
print("=" * 80)
print("Если скрипт submit.py всё ещё не работает, возможно, сервер")
print("проверки localhost:3002 подключается к другому экземпляру PostgreSQL.")
print("Проверьте, нет ли другого контейнера PostgreSQL с портом 5432.")