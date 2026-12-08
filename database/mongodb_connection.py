from pymongo import MongoClient
from pymongo.errors import ConnectionFailure
#step 1: config
#step 2: connect
#step 3: disconnect
#step 4: reconnect
#step 5: exit

class MongoDBConnect:
    def __init__(self, mongo_uri, db_name):
        self.mongo_uri = mongo_uri
        self.db_name = db_name
        self.client = None
        self.db = None

    def connect(self):
        try:
            self.client = MongoClient(self.mongo_uri)
            self.client.server_info()  # test connection

            # print(self.client.server_info())
            self.db = self.client[self.db_name]
            print("---------Connected MongoDB----------")

            return self.db

        except ConnectionFailure as e:
            self.close()
            raise Exception(f'Failed to connect MongoDB: {e}')

    def close(self):
        if self.client is not None:
            self.client.close()
            self.client = None
            self.db = None
        print('---------Closed MongoDB------------')
    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()


