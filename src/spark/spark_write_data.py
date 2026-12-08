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
        # with MySQLConnect(config) as mysql_client:
        #     conn, cursor = mysql_client.connection, mysql_client.cursor

            # try:
            #         database = 'github_data'
            #         cursor.execute(
            #             "SELECT COUNT(*) FROM information_schema.COLUMNS "
            #             "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s AND COLUMN_NAME = 'spark_temp'",
            #             (database, table_name),
            #         )
            #         # if cursor.fetchone()[0] == 0:
            #         #     cursor.execute(f'ALTER TABLE {table_name} ADD COLUMN spark_temp VARCHAR(255)')
            #         conn.commit()
            #
            # except Exception as e:
            #     raise  Exception(f'---Failed to connect to MYSQL: {e}---')

        df.write\
            .format('jdbc')\
            .option('dbtable', table_name)\
            .option('url', jdbc_url)\
            .option('user', config['user'])\
            .option('password', config['password'])\
            .option('driver', os.getenv('MY_JDBC')) \
            .option('truncate', 'true')\
            .mode(mode)\
            .save()

        print(f'------Spark Written data to MYSQL in table: {table_name}------')

    def spark_read_mysql(self, table_name: str, stg_table: str, jdbc_url: str, config: Dict[str, DatabaseConfig]):
        query = (
            f"SELECT t.id, t.login, t.gravatar_id, t.avatar_url, t.api_url "
            f"FROM {table_name} AS t JOIN {stg_table} AS s ON t.id = s.id"
        )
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
        with MySQLConnect(config) as mysql_client:
            conn, cursor = mysql_client.connection, mysql_client.cursor
            try:
                    cursor.execute(f"UPDATE {table_name} SET spark_temp = NULL WHERE spark_temp = 'sparkWrite'")
                    conn.commit()
                    print(f'------Cleared spark_temp in {cursor.rowcount} rows of {table_name}------')
            except Exception as e:
                raise Exception(f'---Failed to clear spark_temp in MYSQL: {e}---') from e

    def upsert_db_to_table(self, config: Dict[str, DatabaseConfig], table: str, stg_table: str):
        with MySQLConnect(config) as mysql_client:
            conn, cursor = mysql_client.connection, mysql_client.cursor
            try:
                query = f"INSERT INTO  {table} (id, login, gravatar_id, avatar_url, api_url)\
                            SELECT s.id, s.login, s.gravatar_id, s.avatar_url, s.api_url FROM {stg_table} AS s\
                            ON DUPLICATE KEY UPDATE login = s.login, gravatar_id = s.gravatar_id, avatar_url = s.avatar_url, api_url = s.api_url"

                cursor.execute(query)
                rows = cursor.rowcount
                conn.commit()

            except Exception as e:
                conn.rollback()
                raise Exception(f'------Upsert {stg_table} → {table} failed: {e}') from e

        print(f'------Upserted {stg_table} → {table}: {rows} rows affected------')

        return rows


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

    def spark_read_mongodb(self, df: DataFrame, database: str, collection: str, uri: str):
        pk = mongo_pk_field(collection)
        if pk not in df.columns:
            raise ValueError(f"DataFrame thiếu cột khóa '{pk}' cho {collection}")
        print(f'------Spark Read data of MongoDB in  {database}.{collection}------')

        df_read = (
                    self.run.read.format('mongodb')
                        .option("spark.mongodb.read.connection.uri", uri)
                        .option("spark.mongodb.read.database", database)
                        .option("spark.mongodb.read.collection", collection)
                        .load()
                        .select('id','login','gravatar_id','avatar_url','api_url')
                   )
        return df_read



    def write_all_db(self, df : DataFrame):

        self.spark_write_mysql(
            df,
            self.db_config['mysql']['stg_table'],
            self.db_config['mysql']['jdbc_url'],
            self.db_config['mysql']['config'],
            mode = 'overwrite'
        )

        self.upsert_db_to_table(
            self.db_config['mysql']['config'],
            self.db_config['mysql']['table'],
            self.db_config['mysql']['stg_table']
        )


        self.spark_write_mongodb(
            df,
            self.db_config['mongodb']['db_name'],
            self.db_config['mongodb']['collection'],
            self.db_config['mongodb']['uri']
        )

