import redis
from redis.exceptions import ConnectionError

class RedisConnect:
    def __init__(self, host, port,  user, password, db_name):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.db_name = db_name
        self.client = None

    def connect(self):
        try:
            self.client = redis.Redis(
                host = self.host,
                port = self.port,
                username=self.user,
                password= self.password,
                db = self.db_name,
                decode_responses=True
            )
            self.client.ping()
            print('------Connected to Redis------')
            return self.client

        except ConnectionError as e:
            raise Exception(f'-----Failed to connect to Redis: {e}-----') from e

    def close(self):
        if self.client is not None:
            self.client.close()
            self.client = None
            print('------Closed connect to Redis')

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()

