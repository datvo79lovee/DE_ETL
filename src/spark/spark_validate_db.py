from pyspark.sql import DataFrame
from pyspark.sql.functions import lit

from config.schemas import mongo_pk_field
from database.mongodb_connection import MongoDBConnect
from database.mysql_connection import MySQLConnect
from database.schema_manager import validate_mongo_schema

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


def check_mongo_collection(uri: str, db_name: str, collection: str, expected_count: int):
    pk = mongo_pk_field(collection)
    errors = []

    with MongoDBConnect(uri, db_name) as mongo:
        db = mongo.db
        coll = db[collection]

        # 1. Số document đếm thẳng trên server
        doc_count = coll.count_documents({})
        if doc_count != expected_count:
            errors.append(f'count_documents = {doc_count}, kỳ vọng {expected_count}')

        # 2. Kiểu BSON của khóa chính phải là long (Int64)
        wrong_type = coll.count_documents({pk: {'$not': {'$type': 'long'}}})
        if wrong_type:
            errors.append(f"{wrong_type} document có '{pk}' không phải kiểu long")

        # 3. Unique index (chặn trùng khóa) và $jsonSchema validator vẫn còn
        try:
            validate_mongo_schema(db)
        except ValueError as e:
            errors.append(str(e))

    print(f'[MongoDB collection] count: {doc_count} | wrong type: {wrong_type} | errors: {len(errors)}')
    if errors:
        raise ValueError('------Check MongoDB collection FAILED------\n- ' + '\n- '.join(errors))
    print('------Check MongoDB collection SUCCESSFUL------')


def check_mongo_vs_mysql(mysql_config: dict, mysql_table: str, uri: str, db_name: str, collection: str):
    #check mongo vs trust
    with MySQLConnect(mysql_config) as mysql_client:
        mysql_client.cursor.execute(f'SELECT COUNT(*) FROM {mysql_table}')
        mysql_count = mysql_client.cursor.fetchone()[0]

    with MongoDBConnect(uri, db_name) as mongo:
        mongo_count = mongo.db[collection].count_documents({})

    print(f'[Mongo vs MySQL] mysql: {mysql_count} | mongo: {mongo_count}')
    if mysql_count != mongo_count:
        raise ValueError('------Check Mongo vs MySQL FAILED: số dòng khác nhau------')
    print('------Check Mongo vs MySQL SUCCESSFUL------')


def validate_mysql(writer, dfActor: DataFrame, mysql_config: dict):
    dfMysql = writer.spark_read_mysql(
        mysql_config['table'], mysql_config['stg_table'], mysql_config['jdbc_url'], mysql_config['config']
    )
    ok, dfMissingMysql, dfExtraMysql = validate(dfActor, dfMysql, label='MySQL')
    if not ok:
        print('Dòng có trong nguồn nhưng thiếu/sai trong MySQL:')
        dfMissingMysql.show(5, truncate=False)
        print('Dòng có trong MySQL nhưng không có trong nguồn:')
        dfExtraMysql.show(5, truncate=False)
        raise ValueError('------Validate MySQL FAILED------')


def validate_mongodb(writer, dfActor: DataFrame, mongodb_config: dict):
    dfMongo = writer.spark_read_mongodb(
        dfActor, mongodb_config['db_name'], mongodb_config['collection'], mongodb_config['uri']
    )
    ok, dfMissingMongo, dfExtraMongo = validate(dfActor, dfMongo, label='MongoDB')
    if not ok:
        print('Dòng có trong nguồn nhưng thiếu/sai trong MongoDB:')
        dfMissingMongo.show(5, truncate=False)
        print('Dòng có trong MongoDB nhưng không có trong nguồn:')
        dfExtraMongo.show(5, truncate=False)
        raise ValueError('------Validate MongoDB FAILED------')

    check_mongo_collection(
        mongodb_config['uri'], mongodb_config['db_name'], mongodb_config['collection'], dfActor.count()
    )


def validate_all(writer, dfActor: DataFrame, spark_config: dict):
    mysql_config = spark_config['mysql']
    mongodb_config = spark_config['mongodb']

    validate_mysql(writer, dfActor, mysql_config)
    validate_mongodb(writer, dfActor, mongodb_config)
    check_mongo_vs_mysql(
        mysql_config['config'], mysql_config['table'],
        mongodb_config['uri'], mongodb_config['db_name'], mongodb_config['collection'],
    )
