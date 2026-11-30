from pyspark.sql import SparkSession
from typing import Dict, List, Optional
from config.database_config import get_database_config
import os

class SparkConnect:
    def __init__(
            self,
            app_name: str,
            master_url: str = 'local[*]',
            executor_memory: Optional[str] = '4g',
            executor_cores: Optional[int] = 2,
            num_executors: Optional[int] = 3,
            driver_memory: Optional[str] = '2g',
            jars: Optional[List[str]] = None,
            spark_conf: Optional[Dict[str, str]]= None,
            log_level: str = 'WARN'
                 ):

        self.app_name = app_name
        self.run = self.create_spark_session(master_url, executor_memory, executor_cores, num_executors, driver_memory, jars, spark_conf, log_level)

    def create_spark_session(self,
            # app_name: str,
            master_url: str = 'local[*]',
            executor_memory: Optional[str] = '4g',
            executor_cores: Optional[int] = 2,
            num_executors: Optional[int] = 3,
            driver_memory: Optional[str] = '2g',
            jars: Optional[List[str]] = None,
            spark_conf: Optional[Dict[str, str]]= None,
            log_level: str = 'WARN'
    ) -> SparkSession:

        builder = SparkSession.builder.appName(self.app_name).master(master_url)

        if executor_memory:
            builder.config('spark.executor.memory', executor_memory)

        if executor_cores:
            builder.config('spark.executor.cores', executor_cores)

        if num_executors:
            builder.config('spark.executor.instances', num_executors)

        if driver_memory:
            builder.config('spark.driver.memory', driver_memory)
    #D:\DE_ETL_102\lib\mysql-connector-j-26.10.0.jar
        if jars:
            jars_path = ','.join([os.path.abspath(jar) for jar in jars])
            builder.config('spark.jars', jars_path)

        #{'spark.sql.shuffle.partition' : '10'}

        if spark_conf:
            for key, val in spark_conf.items():
                builder.config(key, val)

        spark = builder.getOrCreate()

        spark.sparkContext.setLogLevel(log_level)

        return spark

    def stop(self):
        if self.run is not None:
            self.run.stop()
            self.run = None
            print('------Stopped Spark Session------')

