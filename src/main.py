from dataclasses import asdict
from database.schema_manager import validate_mongo_schema, create_mongodb_schema
from database.mongodb_connection import MongoDBConnect
from database.mysql_connection import MySQLConnect
from database.schema_manager import create_mysql_db, validate_mysql_schema
from config.database_config import get_database_config
# from database.redis_connection import RedisConnect
# from database.schema_manager import create_redis_schema, validate_redis_schema

def main(config):
    #MongoDB
    mongoConfig = config['mongodb']
    with MongoDBConnect(mongoConfig.uri, mongoConfig.db_name) as mongo_client:
        db = mongo_client.db

        for collection_name in db.list_collection_names():
            db.drop_collection(collection_name)

        create_mongodb_schema(db)
        validate_mongo_schema(db)


    #MySQL
    mysqlConfig = {
        k: v for k, v in asdict(config['mysql']).items()\
        if k in ('host', 'port', 'user', 'password')
                   }
    db_name = config['mysql'].database

    with MySQLConnect(mysqlConfig) as mysql_client:
        conn = mysql_client.connection
        cursor = mysql_client.cursor
        create_mysql_db(conn,cursor, db_name)
        # cursor.execute('INSERT INTO github_users (id, login, gravatar_id, avatar_url, api_url) VALUES (%s, %s, %s, %s, %s)', (0, 'abcd', '', 'https://chariotsolutions.com/blog/post/developing-a-coding-test-for-data-engineering/?utm_source=chatgpt.com&fbclid=IwY2xjawV8d4NleHRuA2FlbQIxMABwZG9mBWJyaWQRMWRXaE9TWWZpZUh1OTkxRXlzcnRjBmFwcF9pZBAyMjIwMzkxNzg4MjAwODkyAAEf1iHG0wAH9FGlMuPBkRBs37Y63CgZN7zfHa0FPmysZ7c_l19GZD9vCfLUmr0_aem_MJiEt3WaG_BazOXYgBPybA', 'test'))
        conn.commit()
        validate_mysql_schema(cursor)

    # #Redis
    # redisConfig = config['redis']
    #
    # with RedisConnect(redisConfig.host, redisConfig.port, redisConfig.user, redisConfig.password, redisConfig.database
    # ) as redis_client:
    #     create_redis_schema(redis_client.connect())
    #     validate_redis_schema(redis_client.connect())


if __name__ == '__main__':
    config = get_database_config()
    main(config)
