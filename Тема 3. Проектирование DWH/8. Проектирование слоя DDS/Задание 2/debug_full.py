import psycopg2
import pandas as pd

PORT = 15432
USER = "jovyan"
PASSWORD = "jovyan"
DATABASE = "de"

print("=" * 80)
print("ДИАГНОСТИКА ПОДКЛЮЧЕНИЯ К БАЗЕ ДАННЫХ")
print("=" * 80)

try:
    conn = psycopg2.connect(
        host="localhost",
        port=PORT,
        user=USER,
        password=PASSWORD,
        database=DATABASE
    )
    cursor = conn.cursor()
    print(f"✅ Подключено к {DATABASE}")
    
    # 1. Проверяем список всех таблиц в схеме public
    cursor.execute("""
        SELECT table_name 
        FROM information_schema.tables 
        WHERE table_schema = 'public'
        ORDER BY table_name
    """)
    tables = cursor.fetchall()
    print(f"\n📋 Таблицы в схеме public:")
    for table in tables:
        print(f"   - {table[0]}")
    
    # 2. Проверяем структуру таблицы dm_users
    cursor.execute("""
        SELECT 
            column_name,
            data_type,
            is_nullable,
            ordinal_position
        FROM information_schema.columns
        WHERE table_schema = 'public' 
          AND table_name = 'dm_users'
        ORDER BY ordinal_position
    """)
    
    columns = cursor.fetchall()
    print(f"\n📊 Структура таблицы dm_users:")
    if len(columns) == 0:
        print("   ❌ Таблица dm_users НЕ НАЙДЕНА в information_schema!")
    else:
        print(f"   ✅ Найдено {len(columns)} колонок:")
        for col in columns:
            print(f"      - {col[0]}: {col[1]}, nullable={col[2]}, pos={col[3]}")
    
    # 3. Проверяем данные
    cursor.execute("SELECT COUNT(*) FROM public.dm_users")
    count = cursor.fetchone()[0]
    print(f"\n📈 Количество строк в таблице: {count}")
    
    # 4. Проверяем search_path
    cursor.execute("SHOW search_path")
    search_path = cursor.fetchone()[0]
    print(f"\n🔍 search_path: {search_path}")
    
    # 5. Проверяем текущую схему
    cursor.execute("SELECT current_schema()")
    current_schema = cursor.fetchone()[0]
    print(f"📁 current_schema: {current_schema}")
    
    # 6. Проверяем, видит ли таблицу pg_class
    cursor.execute("""
        SELECT relname 
        FROM pg_class 
        WHERE relname = 'dm_users'
    """)
    pg_class_result = cursor.fetchone()
    print(f"\n📚 pg_class: {'найдена' if pg_class_result else 'не найдена'}")
    
    cursor.close()
    conn.close()
    
    print("\n" + "=" * 80)
    print("ВЫВОД В ФОРМАТЕ, КОТОРЫЙ ОЖИДАЕТ SUBMIT.PY:")
    print("=" * 80)
    
    # Имитируем запрос submit.py
    conn2 = psycopg2.connect(
        host="localhost",
        port=PORT,
        user=USER,
        password=PASSWORD,
        database=DATABASE
    )
    cursor2 = conn2.cursor()
    
    cursor2.execute("""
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
          AND table_schema = 'public'
        ORDER BY ordinal_position
    """)
    
    result = cursor2.fetchall()
    
    if len(result) == 0:
        print("❌ ПУСТОЙ РЕЗУЛЬТАТ - таблица не найдена в information_schema!")
    else:
        # Выводим в виде таблицы как в submit.py
        df = pd.DataFrame(result, columns=['table_name', 'column_name', 'data_type', 'is_nullable', 
                                           'character_maximum_length', 'numeric_precision', 'numeric_scale'])
        print(df.to_string(index=False))
        
    cursor2.close()
    conn2.close()
    
except Exception as e:
    print(f"❌ Ошибка: {e}")
    import traceback
    traceback.print_exc()