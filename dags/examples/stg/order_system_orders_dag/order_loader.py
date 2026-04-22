from lib.pg_connect import PgConnect
from lib.dict_util import json2str
from typing import List, Dict, Any
from datetime import datetime
import json

class OrderLoader:
    def __init__(self, pg_dest: PgConnect, wf_key: str):
        self.pg_dest = pg_dest
        self.wf_key = wf_key

    def save_orders(self, orders: List[Dict[str, Any]]) -> None:
        with self.pg_dest.connection() as conn:
            with conn.cursor() as cur:
                for order in orders:
                    cur.execute("""
                        INSERT INTO stg.ordersystem_orders (object_id, object_value, update_ts)
                        VALUES (%(object_id)s, %(object_value)s, %(update_ts)s)
                        ON CONFLICT (object_id) DO UPDATE SET
                            object_value = EXCLUDED.object_value,
                            update_ts = EXCLUDED.update_ts
                    """, {
                        'object_id': str(order['_id']),
                        'object_value': json.dumps(order),
                        'update_ts': order.get('update_ts', datetime.now())
                    })
                conn.commit()

    def load_orders(self, last_loaded_ts: datetime, limit: int, collection_loader) -> List[Dict[str, Any]]:
        orders = collection_loader.get_orders(last_loaded_ts, limit)
        if orders:
            self.save_orders(orders)
        return orders
