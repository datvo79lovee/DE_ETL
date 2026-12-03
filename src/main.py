from dataclasses import asdict
from bson import Int64
from database.schema_manager import validate_mongo_schema, create_mongodb_schema
from database.mongodb_connection import MongoDBConnect
from database.mysql_connection import MySQLConnect
from database.schema_manager import create_mysql_db, validate_mysql_schema
from config.database_config import get_database_config
from database.redis_connection import RedisConnect
from database.schema_manager import create_redis_schema, validate_redis_schema
def main(config):
    #MongoDB
    mongoConfig = config['mongodb']
    user = {
        "id": Int64(2),
        "login": "GoogleCodeExporter",
        "gravatar_id": "",
        "avatar_url": "https://avatars.githubusercontent.com/u/9614759?",
        "api_url": "https://api.github.com/users/GoogleCodeExporter"
        }
    with MongoDBConnect(mongoConfig.uri, mongoConfig.db_name) as mongo_client:
        db = mongo_client.db

        for collection_name in db.list_collection_names():
            db.drop_collection(collection_name)

        create_mongodb_schema(db)
        result = db['github_users'].insert_one(user)
        print("MongoDB inserted:", result.inserted_id)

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

        sql = '''INSERT INTO github_users (id, login, gravatar_id, avatar_url, api_url, html_url, user_type, site_admin)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)'''

        values = (1, 'datvo79lovee', None, 'https://example.com/avatar.png',
                  'https://api.github.com/users/datvo79lovee', 'https://github.com/datvo79lovee', 'User', False)

        cursor.execute(sql, values)
        conn.commit()
        print('-----Insserted data to table in MySQl')

        validate_mysql_schema(cursor)

    #Redis
    redisConfig = config['redis']

    with RedisConnect(redisConfig.host, redisConfig.port, redisConfig.user, redisConfig.password, redisConfig.database
    ) as redis_client:
        create_redis_schema(redis_client.connect())
        validate_redis_schema(redis_client.connect())


if __name__ == '__main__':
    config = get_database_config()
    main(config)