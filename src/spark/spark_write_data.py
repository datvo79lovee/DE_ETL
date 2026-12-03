from dotenv import load_dotenv
from pyspark.sql import DataFrame
from typing import Dict
import os
from config.database_config import DatabaseConfig

load_dotenv()

class SparkWriteData:
    def __init__(self, run, db_config):
        self.run = run
        self.db_config = db_config

    def spark_write_mysql(self, df : DataFrame, table_name: str, jdbc_url: str, config: Dict[str, DatabaseConfig], mode: str = 'append'):
        # try:
        #     mysql_client = MySQLConnect(config)
        #     mysql_client.connect()
        #     mysql_client.close()
        #
        # except Exception as e:
        #     raise  Exception(f'---Failed to connect to MYSQL: {e}---')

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

    def spark_write_mongodb(self, df: DataFrame, database: str, collection: str, uri: str, mode = 'append'):
        (
            df.write.format("mongodb")
            .option("spark.mongodb.write.connection.uri", uri)
            .option("spark.mongodb.write.database", database)
            .option("spark.mongodb.write.collection", collection)
            .option('idFieldList', 'id')
            .option('operationType', 'replace')
            .mode(mode)
            .save()
        )

        print(f'------Spark Written data to MongoDB in {database}.{collection}------')

    def write_all_db(self, df : DataFrame, mode: str = 'append'):

        # self.spark_write_mysql(
        #     df,
        #     self.db_config['mysql']['table'],
        #     self.db_config['mysql']['jdbc_url'],
        #     self.db_config['mysql']['config'],
        #     mode
        # )

        self.spark_write_mongodb(
            df,
            self.db_config['mongodb']['db_name'],
            self.db_config['mongodb']['collection'],
            self.db_config['mongodb']['uri'],
            mode
        )

