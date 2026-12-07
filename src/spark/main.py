from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql.functions import col

from config.database_config import get_database_config, get_spark_config
from config.schemas import get_spark_schema
from config.spark_config import SparkConnect
# from spark_validate_data import add_marker, backfill_and_revalidate, split_missing, validate
from spark_write_data import SparkWriteData

ROOT = Path(__file__).resolve().parents[2]
data_path = ROOT / 'data' / '2015-03-01-17.json'

# True: ghi dữ liệu trước khi validate (bảng đang trống).
# False: chỉ đọc lại + validate + ghi bù (bảng đã có dữ liệu, append sẽ Duplicate entry).
WRITE_FIRST = True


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
    spark_conn = create_spark()
    spark_config = get_spark_config()
    # mysql_config = spark_config['mysql']

    df = spark_conn.run.read.schema(get_spark_schema()).json(str(data_path))
    dfActor = extract_actors(df).cache()

    writer = SparkWriteData(spark_conn.run, spark_config)
    # if WRITE_FIRST:
        # writer.write_all_db(add_marker(dfActor))
    writer.write_all_db(dfActor)
    # dfRead = writer.spark_read_mysql(mysql_config['table'], mysql_config['jdbc_url'], mysql_config['config'])
    # ok, dfMissing, df_extra = validate(dfActor, dfRead)

    # if not ok:
    #     dfLost, dfWrong = split_missing(dfMissing, dfRead)
    #     if dfWrong.count() > 0:
    #         dfWrong.show(5, truncate=False)
    #         raise ValueError('Có dòng sai giá trị trong DB: append không sửa được, cần upsert')
    #     if dfLost.count() > 0:
    #         backfill_and_revalidate(writer, dfActor, dfLost, mysql_config)
    #     else:
    #         raise ValueError('------Validate Failed------')

    # writer.clear_marker_mysql(mysql_config['table'], mysql_config['config'])

    spark_conn.run.stop()


if __name__ == '__main__':
    main()
