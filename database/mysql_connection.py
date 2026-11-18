import mysql.connector
from mysql.connector import Error



class MySQLConnect:
    def __init__(self, config):
        self.config = config
        self.connection = None
        self.cursor = None

    def connect(self):
        try:
            self.connection = mysql.connector.connect(**self.config)
            self.cursor = self.connection.cursor()

            print("---------Connected MYSQL----------")
            return self.cursor, self.connection

        except Error as e:
            self.close()
            raise Exception(f"Failed to connect to MYSQL: {e}") from e

    def close(self):
        if self.cursor is not None:
            self.cursor.close()
            self.cursor = None

        if self.connection is not None:
            if self.connection.is_connected():
                self.connection.close()
                print("---------Closed MYSQL------------")

            self.connection = None

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()