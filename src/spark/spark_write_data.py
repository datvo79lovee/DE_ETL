from dotenv import load_dotenv
from pyspark.sql import DataFrame
from typing import Dict
import os
from config.database_config import DatabaseConfig
from database.mysql_connection import MySQLConnect

class SparkWriteData:
    def __init__(self, run, db_config):
        self.run = run
        self.db_config = db_config

    def spark_write_mysql(self, df : DataFrame, table_name: str, jdbc_url: str, config: Dict[str, DatabaseConfig], mode: str = 'append'):
        load_dotenv()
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

    def write_all_db(self, df : DataFrame, mode: str = 'append'):

        self.spark_write_mysql(
            df,
            self.db_config['mysql']['table'],
            self.db_config['mysql']['jdbc_url'],
            self.db_config['mysql']['config'],
            mode
        )

