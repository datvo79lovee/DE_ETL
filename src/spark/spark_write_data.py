from dotenv import load_dotenv
from pyspark.sql import DataFrame
from typing import Dict
import os
from config.database_config import DatabaseConfig
from config.schemas import mongo_pk_field
from database.mysql_connection import MySQLConnect

load_dotenv()

class SparkWriteData:
    def __init__(self, run, db_config):
        self.run = run
        self.db_config = db_config

    def spark_write_mysql(self, df : DataFrame, table_name: str, jdbc_url: str, config: Dict[str, DatabaseConfig], mode: str = 'append'):
        try:
            with MySQLConnect(config) as mysql_client:
                conn, cursor = mysql_client.connection, mysql_client.cursor
                database = 'github_data'
                cursor.execute(
                    "SELECT COUNT(*) FROM information_schema.COLUMNS "
                    "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s AND COLUMN_NAME = 'spark_temp'",
                    (database, table_name),
                )
                if cursor.fetchone()[0] == 0:
                    cursor.execute(f'ALTER TABLE {table_name} ADD COLUMN spark_temp VARCHAR(255)')
                conn.commit()


        except Exception as e:
            raise  Exception(f'---Failed to connect to MYSQL: {e}---')

        df.write\
            .format('jdbc')\
            .option('dbtable', table_name)\
            .option('url', jdbc_url)\
            .option('user', config['user'])\
            .option('password', config['password'])\
            .option('driver', os.getenv('MY_JDBC'))\
            .mode(mode)\
            .save()

        print(f'------Spark Written data to MYSQL in table: {table_name}------')

    def spark_read_mysql(self, table_name: str, jdbc_url: str, config: Dict[str, DatabaseConfig]):
        query = f"SELECT id, login, gravatar_id, avatar_url, api_url FROM {table_name} WHERE spark_temp = 'sparkWrite'"
        df = self.run.read\
            .format('jdbc')\
            .option('query', query)\
            .option('url', jdbc_url)\
            .option('user', config['user'])\
            .option('password', config['password'])\
            .option('driver', os.getenv('MY_JDBC'))\
            .load()
        return df

    def clear_marker_mysql(self, table_name: str, config: Dict[str, DatabaseConfig]):
        try:
            with MySQLConnect(config) as mysql_client:
                conn, cursor = mysql_client.connection, mysql_client.cursor
                cursor.execute(f"UPDATE {table_name} SET spark_temp = NULL WHERE spark_temp = 'sparkWrite'")
                conn.commit()
                print(f'------Cleared spark_temp in {cursor.rowcount} rows of {table_name}------')
        except Exception as e:
            raise Exception(f'---Failed to clear spark_temp in MYSQL: {e}---') from e

    def spark_write_mongodb(self, df: DataFrame, database: str, collection: str, uri: str, mode = 'append'):
        pk = mongo_pk_field(collection)
        if pk not in df.columns:
            raise ValueError(f"DataFrame thiếu cột khóa '{pk}' cho {collection}")
        (
            df.write.format("mongodb")
            .option("spark.mongodb.write.connection.uri", uri)
            .option("spark.mongodb.write.database", database)
            .option("spark.mongodb.write.collection", collection)
            .option('idFieldList', pk)
            .option('operationType', 'replace')
            .mode(mode)
            .save()
        )

        print(f'------Spark Written data to MongoDB in {database}.{collection}------')

    def write_all_db(self, df : DataFrame, mode: str = 'append'):

        self.spark_write_mysql(
            df,
            self.db_config['mysql']['table'],
            self.db_config['mysql']['jdbc_url'],
            self.db_config['mysql']['config'],
            mode
        )

        self.spark_write_mongodb(
            df,
            self.db_config['mongodb']['db_name'],
            self.db_config['mongodb']['collection'],
            self.db_config['mongodb']['uri'],
            mode
        )

