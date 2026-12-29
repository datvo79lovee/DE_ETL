import argparse
import os
import sys
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql.functions import col

from config.database_config import get_database_config, get_spark_config
from config.schemas import get_spark_schema
from config.spark_config import SparkConnect
from spark_write_data import SparkWriteData
from spark_validate_db import validate_all

os.environ['PYSPARK_PYTHON'] = sys.executable

ROOT = Path(__file__).resolve().parents[2]

def create_spark():
    db_configs = get_database_config()
    return SparkConnect(
        app_name='79lovee',
        master_url='local[*]',
        executor_memory='2g',
        executor_cores=1,
        num_executors=1,
        driver_memory='2g',
        jars=[db_configs['mysql'].jar_path, db_configs['mongodb'].jar_path],
        log_level='WARN',  # ERROR, WARN, INFO, OFF
    )


def extract_actors(df: DataFrame) -> DataFrame:
    return df.select(
        col('actor.id').alias('id'),
        col('actor.login').alias('login'),
        col('actor.gravatar_id').alias('gravatar_id'),
        col('actor.avatar_url').alias('avatar_url'),
        col('actor.url').alias('api_url'),
    ).filter(col('id').isNotNull()).dropDuplicates(['id'])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--hour', required=True)  # ví dụ: 2015-03-01-17
    args = parser.parse_args()
    data_path = ROOT / 'data' / f'{args.hour}.json.gz'
    batch_hour = datetime.strptime(args.hour, '%Y-%m-%d-%H')

    spark_conn = create_spark()
    spark_config = get_spark_config()
    mysql_config = spark_config['mysql']['config']
    writer = SparkWriteData(spark_conn.run, spark_config)

    writer.save_batch_status(mysql_config, batch_hour, 'RUNNING')
    try:
        df = spark_conn.run.read.schema(get_spark_schema()).json(str(data_path))
        dfActor = extract_actors(df).cache()

        rows = writer.write_all_db(dfActor)
        validate_all(writer, dfActor, spark_config)

        writer.save_batch_status(mysql_config, batch_hour, 'SUCCESS', rows_written=rows)
    except Exception as e:
        writer.save_batch_status(mysql_config, batch_hour, 'FAILED', error_message=str(e)[:1000])
        raise
    finally:
        spark_conn.run.stop()


if __name__ == '__main__':
    main()
