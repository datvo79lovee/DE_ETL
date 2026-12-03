from pyspark.sql.functions import col
from config.database_config import get_database_config, get_spark_config
from config.spark_config import SparkConnect
from spark_write_data import SparkWriteData
from config.schemas import get_spark_schema
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
data_path = ROOT / 'data' / '2015-03-01-17.json'
jar_path = ROOT / 'lib' / 'mysql-connector-j-26.10.0.jar'

def main():
    db_configs = get_database_config()

    jars_file = [
        db_configs['mysql'].jar_path,
        db_configs['mongodb'].jar_path,
        # db_configs['redis'].jar_path,

    ]

    # spark_conf = {
    #     'spark.jars.packages': (
    #         'mysql:mysql-connector-java:26.10.0'
    #     )
    # }

    spark_conn = SparkConnect(
        app_name = '79lovee',
        master_url = 'local[*]',
        executor_memory = '2g',
        executor_cores = 1,
        num_executors = 1,
        driver_memory = '2g',
        jars = jars_file,
        # spark_conf = spark_conf,
        log_level = 'WARN' #ERROR, WARN, INFO, OFF
    )


    schemaFile = get_spark_schema()
    df = spark_conn.run.read.schema(schemaFile).json(str(data_path))
    # df.printSchema()
    # df.show()

    dfActor = df.select(
        col('actor.id').alias('id'),
        col('actor.login').alias('login'),
        col('actor.gravatar_id').alias('gravatar_id'),
        col('actor.avatar_url').alias('avatar_url'),
        col('actor.url').alias('api_url'),
    ).filter(col('id').isNotNull()).dropDuplicates(['id'])
    # dfActor.show(truncate=False)

    # dfRepository = df.select(
    #     col('repo.id').alias('repo_id'),
    #     col('repo.name').alias('repo_name'),
    #     col('repo.url').alias('repo_url')
    # )
    # print(dfActor.filter(col('id').isNull()).count()) 1
    # dfRepository.show(truncate=False)
    # df.show()
    print(dfActor.count())

    spark_config = get_spark_config()
    # # print(spark_config)
    df_write_table_Actor = SparkWriteData(spark_conn.run, spark_config)
    df_write_table_Actor.write_all_db(dfActor)
    spark_conn.run.stop()


if __name__ == '__main__':
    main()