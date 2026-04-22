from lib.mongo_connect import MongoConnect
from typing import List, Dict, Any
from datetime import datetime

class OrderReader:
    def __init__(self, mongo_connect: MongoConnect):
        self.dbs = mongo_connect.client()

    def get_orders(self, last_loaded_ts: datetime, limit: int) -> List[Dict[str, Any]]:
        filter = {}
        if last_loaded_ts:
            filter['update_ts'] = {'$gt': last_loaded_ts}
        sort = [('update_ts', 1)]
        docs = list(self.dbs.get_collection("orders").find(filter=filter, sort=sort, limit=limit))
        return docs
