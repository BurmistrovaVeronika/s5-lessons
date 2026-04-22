from lib.pg_connect import PgConnect
from lib.dict_util import json2str
from psycopg.rows import class_row
from typing import List, Dict, Any
from datetime import datetime
import json

class UserLoader:
    def __init__(self, pg_dest: PgConnect, wf_key: str):
        self.pg_dest = pg_dest
        self.wf_key = wf_key

    def save_users(self, users: List[Dict[str, Any]]) -> None:
        with self.pg_dest.connection() as conn:
            with conn.cursor() as cur:
                for user in users:
                    cur.execute("""
                        INSERT INTO stg.ordersystem_users (object_id, object_value, update_ts)
                        VALUES (%(object_id)s, %(object_value)s, %(update_ts)s)
                        ON CONFLICT (object_id) DO UPDATE SET
                            object_value = EXCLUDED.object_value,
                            update_ts = EXCLUDED.update_ts
                    """, {
                        'object_id': str(user['_id']),
                        'object_value': json.dumps(user),
                        'update_ts': user.get('update_ts', datetime.now())
                    })
                conn.commit()

    def load_users(self, last_loaded_ts: datetime, limit: int, collection_loader) -> List[Dict[str, Any]]:
        users = collection_loader.get_users(last_loaded_ts, limit)
        if users:
            self.save_users(users)
        return users
