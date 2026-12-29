from dotenv import load_dotenv
from pyspark.sql import DataFrame
from typing import Dict
import os
from config.database_config import DatabaseConfig
from config.schemas import mongo_pk_field, get_redis_schema
from database.mongodb_connection import MongoDBConnect
from database.mysql_connection import MySQLConnect
from database.redis_connection import RedisConnect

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

    def save_batch_status(self, config: Dict[str, DatabaseConfig], batch_hour, status: str, rows_written=None, error_message=None):
        query = """
            INSERT INTO etl_batch_control (batch_hour, status, rows_written, error_message)
            VALUES (%s, %s, %s, %s) AS new
            ON DUPLICATE KEY UPDATE
                status = new.status,
                rows_written = new.rows_written,
                error_message = new.error_message
        """
        with MySQLConnect(config) as mysql_client:
            conn, cursor = mysql_client.connection, mysql_client.cursor
            cursor.execute(query, (batch_hour, status, rows_written, error_message))
            conn.commit()

        print(f'------Batch {batch_hour}: {status}------')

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

    def spark_write_redis(self, df: DataFrame, config: dict, num_partitions: int = 4, batch_size: int = 500):
        schema = get_redis_schema()
        prefix = schema['key_prefix']  # 'github_user:'
        id_set = schema['id_set']  # 'index:github_user'
        pk = schema['pk']  # 'id'
        fields = schema['fields']  # ['login', 'gravatar_id', 'avatar_url', 'api_url']

        cols = [pk, *fields]
        missing = [i for i in cols if i not in df.columns]
        if missing:
            raise ValueError(f'------Thieu cot: {missing}------')

        def write_partition(rows): #
            with RedisConnect(**config) as redis_conn:
                pipe = redis_conn.client.pipeline(transaction=True)
            #row = Row(id=679979, login='79Lovee', gravatar_id='', avatar_url='https://a/1', api_url='https://u/1')
                pending = 0
                for row in rows:
                    row_id = row[pk] #row['id']
                    key = f'{prefix}{row_id}' #hash
                    mapping = {f: '' if row[f] is None else str(row[f]) for f in fields} #ex: row[f] ~ Row['login'] = 79lovee

                    pipe.delete(key)
                    pipe.hset(key, mapping=mapping) #{'{prefix}{row_id}' :{login:..., gravatar_id: '', avatar_url: ..., api_url: ... }}
                    pipe.sadd(id_set, row_id) # the vao key '{index:github_user}' : row_id

                    pending += 1
                    if pending>= batch_size:
                        pipe.execute()
                        pending = 0

                if pending:
                    pipe.execute()

        df.select(*cols)\
            .coalesce(num_partitions)\
            .foreachPartition(write_partition)
        print(f'------Spark Written data to Redis: {prefix}<id> + {id_set}------')

    def delete_mongodb(self, ids: list, database: str, collection: str, uri: str):
        pk = mongo_pk_field(collection)
        with MongoDBConnect(uri, database) as mongo:
            result = mongo.db[collection].delete_many({pk: {'$in': ids}})
        print(f'------Deleted {result.deleted_count} documents in {database}.{collection}------')

    def delete_redis(self, ids: list, config: dict):
        schema = get_redis_schema()
        with RedisConnect(**config) as redis_conn:
            pipe = redis_conn.client.pipeline(transaction=True) #gom nhiều lệnh rồi gửi một lần
            for row_id in ids:
                pipe.delete(f"{schema['key_prefix']}{row_id}")
                pipe.srem(schema['id_set'], row_id)#Set REMove
            pipe.execute()
        print(f'------Deleted {len(ids)} ids in Redis------')

    def write_all_db(self, df : DataFrame):

        self.spark_write_mysql(
            df,
            self.db_config['mysql']['stg_table'],
            self.db_config['mysql']['jdbc_url'],
            self.db_config['mysql']['config'],
            mode = 'overwrite'
        )

        rows = self.upsert_db_to_table(
            self.db_config['mysql']['config'],
            self.db_config['mysql']['table'],
            self.db_config['mysql']['stg_table']
        )


        # self.spark_write_mongodb(
        #     df,
        #     self.db_config['mongodb']['db_name'],
        #     self.db_config['mongodb']['collection'],
        #     self.db_config['mongodb']['uri']
        # )

        # self.spark_write_redis(
        #     df,
        #     self.db_config['redis']['config']
        # )

        return rows
