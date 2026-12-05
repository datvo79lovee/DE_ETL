from pyspark.sql import DataFrame
from pyspark.sql.functions import lit

MARKER_COL = 'spark_temp'
MARKER_VALUE = 'sparkWrite'


def add_marker(df: DataFrame) -> DataFrame:
    return df.withColumn(MARKER_COL, lit(MARKER_VALUE))


def compare(df_source: DataFrame, df_read: DataFrame):
    df_missing = df_source.exceptAll(df_read)   # có trong nguồn, không có/sai trong DB
    df_extra = df_read.exceptAll(df_source)     # có trong DB, không có trong nguồn
    return df_missing, df_extra


def validate(df_source: DataFrame, df_read: DataFrame, label: str = 'MySQL'):
    source_count = df_source.count()
    if source_count == 0:
        raise ValueError('Nguồn rỗng: không có gì để validate')

    read_count = df_read.count()
    df_missing, df_extra = compare(df_source, df_read)
    missing_count = df_missing.count()
    extra_count = df_extra.count()
    print(f'[{label}] source: {source_count} | db: {read_count} | missing: {missing_count} | extra: {extra_count}')

    ok = missing_count == 0 and extra_count == 0 and source_count == read_count
    if ok:
        print(f'------Validate {label} SUCCESSFUL------')
    return ok, df_missing, df_extra


def split_missing(df_missing: DataFrame, df_read: DataFrame):
    df_lost = df_missing.join(df_read, 'id', 'left_anti')    # id không có trong DB
    df_wrong = df_missing.join(df_read, 'id', 'left_semi')   # id có nhưng giá trị khác
    return df_lost, df_wrong


def backfill_and_revalidate(writer, df_source: DataFrame, df_lost: DataFrame, mysql_cfg: dict):
    print(f'------Backfill {df_lost.count()} missing rows------')
    writer.spark_write_mysql(
        add_marker(df_lost),
        mysql_cfg['table'],
        mysql_cfg['jdbc_url'],
        mysql_cfg['config'],
    )

    df_read_after = writer.spark_read_mysql(mysql_cfg['table'], mysql_cfg['jdbc_url'], mysql_cfg['config'])
    ok, df_missing, df_extra = validate(df_source, df_read_after, 'MySQL after backfill')
    if not ok:
        raise ValueError('------Validate after backfill FAILED------')
