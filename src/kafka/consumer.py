import os
import sys
from pathlib import Path

from pyspark.sql import DataFrame, Window
from pyspark.sql.functions import coalesce, col, from_json, row_number

from config.database_config import get_database_config, get_spark_config
from config.schemas import get_debezium_user_schema
from config.spark_config import SparkConnect
from spark.spark_write_data import SparkWriteData

os.environ['PYSPARK_PYTHON'] = sys.executable

ROOT = Path(__file__).resolve().parents[2]
checkpoint_path = ROOT / 'checkpoint' / 'github_users'


def create_spark():
    db_configs = get_database_config()
    return SparkConnect(
        app_name='kafka-to-stores',
        driver_memory='1g',
        jars=[db_configs['mongodb'].jar_path],
        spark_conf={
            'spark.jars.packages': 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9',
            'spark.sql.shuffle.partitions': '4',
        },
    )


# value (JSON) -> các cột offset, op, after, id; bỏ tombstone (value null)
def parse_events(df: DataFrame) -> DataFrame:
    return df.filter(col('value').isNotNull())\
                .select(
                    'offset',
                    from_json(col('value').cast('string'), get_debezium_user_schema())\
                    .alias('data'),
    ).select(
        'offset',
        col('data.op').alias('op'),
        col('data.after').alias('after'),
        coalesce(col('data.after.id'), col('data.before.id')).alias('id'),
    )
# SELECT offset,
#        data.op AS op,
#        data.after AS after,
#        COALESCE(data.after.id, data.before.id) AS id
# FROM (
#     SELECT offset, from_json(CAST(value AS STRING), '<schema>') AS data
#     FROM messages
#     WHERE value IS NOT NULL
# ) t;

# Mỗi id chỉ giữ event mới nhất (offset lớn nhất)
def latest_events(df: DataFrame) -> DataFrame:
    window = Window.partitionBy('id').orderBy(col('offset').desc())
    return df.withColumn('rn', row_number().over(window)).filter(col('rn') == 1)

# SELECT *
# FROM (
#     SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY offset DESC) AS rn
#     FROM events
# ) t
# WHERE rn = 1;

def sync_batch(df: DataFrame, writer: SparkWriteData, spark_config: dict):
    mongodb_config = spark_config['mongodb']
    redis_config = spark_config['redis']

    dfLatest = latest_events(df).cache()
    dfUpsert = dfLatest.filter(col('op').isin('r', 'c', 'u')).select('after.*') #WHERE op IN ('r', 'c', 'u')
    dfDelete = dfLatest.filter(col('op') == 'd').select('id')
    delete_ids = [row['id'] for row in dfDelete.collect()]

    writer.spark_write_mongodb(
        dfUpsert, mongodb_config['db_name'], mongodb_config['collection'], mongodb_config['uri']
    )
    writer.spark_write_redis(dfUpsert, redis_config['config'])

    if delete_ids:
        writer.delete_mongodb(
            delete_ids, mongodb_config['db_name'], mongodb_config['collection'], mongodb_config['uri']
        )
        writer.delete_redis(delete_ids, redis_config['config'])

    dfLatest.unpersist()


def main():
    spark_conn = create_spark()
    spark_config = get_spark_config()
    writer = SparkWriteData(spark_conn.run, spark_config)

    df = (
        spark_conn.run.readStream.format('kafka')
        .option('kafka.bootstrap.servers', 'localhost:9092')
        .option('subscribe', 'github.github_data.github_users')
        .option('startingOffsets', 'earliest')
        .load()
    )

    query = (
        parse_events(df).writeStream
        .foreachBatch(lambda dfBatch, batch_id: sync_batch(dfBatch, writer, spark_config))
        .option('checkpointLocation', str(checkpoint_path))
        .start()
    )
    query.awaitTermination()


if __name__ == '__main__':
    main()
