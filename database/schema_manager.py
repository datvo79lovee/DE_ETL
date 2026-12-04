from pymongo import ASCENDING
from mysql.connector import Error
from config.schemas import get_mongo_schema, get_mysql_schema

def mongo_pk_field(collection_name):
    # Trường đóng vai PRIMARY KEY (có unique index) của từng collection
    return "event_id" if collection_name == "github_fork_events" else "id"

def create_mongodb_schema(db):
    schemas = get_mongo_schema()
    existing_collections = set(db.list_collection_names())

    for collection_name, fields in schemas.items():
        #collection_name: github_fork_events
        required = (
            ['event_id', 'forkee_id'] if collection_name == 'github_fork_events' else ['id']
        )

        properties = {}
        for field, bson_type in fields.items():
            if field in required:
                properties[field]= {'bsonType': bson_type}
            else:
                properties[field] = {'bsonType': [bson_type, 'null']}
        #
        # property =
        #     {
        #         "event_id": {
        #             "bsonType": ["long", "null"]
        #         },
        #         "forkee_id": {
        #             "bsonType": ["string", "null"]
        #         }
        #     }
        #
        #
        #
        #     "event_id": {
        #         "bsonType": ["long", "null"]
        #     }
        #     sau
        #     "event_id": {
        #         "bsonType": "long"
        #     }
        #
        validator = {
            '$jsonSchema': {
                'bsonType': 'object',
                'required': required,
                'properties': properties
            }
        }
        #
        # options = {
        #     "validator": {
        #         "$jsonSchema": {
        #             "bsonType": "object",
        #             "required": ["id"],
        #             "properties": {
        #                 "id":         {"bsonType": "long"},
        #                 "login":      {"bsonType": ["string", "null"]},
        #                 "site_admin": {"bsonType": ["bool", "null"]},
        #             },
        #         }
        #     },
        #     "validationLevel": "strict",
        #     "validationAction": "error",
        # }
        #
        options = {
            "validator": validator,
            "validationLevel": "strict", #Kiểm tra các document được insert hoặc update.
            "validationAction": "error" #Từ chối thao tác ghi nếu không đáp ứng validator.
        }

        if collection_name not in existing_collections:
            db.create_collection(collection_name, **options)
            print(f'Created: {collection_name}')
        else:
            db.command({'collMod': collection_name, **options})
            print(f'Updated: {collection_name}')

        # Mô phỏng PRIMARY KEY bằng unique index
        pk_field = mongo_pk_field(collection_name)

        db[collection_name].create_index(
            [(pk_field, ASCENDING)],
            unique=True
        )

def validate_mongo_schema(db):
    # Kiểm tra cấu trúc (collection, validator, unique index), không kiểm tra dữ liệu:
    # collection rỗng ngay sau khi tạo schema là hợp lệ.
    existing = db.list_collection_names()

    for collection_name in get_mongo_schema():
        if collection_name not in existing:
            raise ValueError(f"MongoDB collection does not exist: {collection_name}")

        options = db[collection_name].options()
        if "$jsonSchema" not in options.get("validator", {}):
            raise ValueError(f"MongoDB collection has no $jsonSchema validator: {collection_name}")

        pk_field = mongo_pk_field(collection_name)
        has_unique_pk = any(
            index.get("unique") and index["key"] == [(pk_field, ASCENDING)]
            for index in db[collection_name].index_information().values()
        )
        if not has_unique_pk:
            raise ValueError(f"MongoDB collection has no unique index on '{pk_field}': {collection_name}")

    print('-----Validated schema in MongoDB-----')

#MySQL
def create_mysql_db(connection, cursor, db_name):
    cursor.execute(f'DROP DATABASE IF EXISTS {db_name}')
    try:
        cursor.execute(f"CREATE DATABASE IF NOT EXISTS {db_name}")
        print(f"Database {db_name} created")
        with open(get_mysql_schema()['sql_file'], 'r') as file:
            sql_script = file.read()
        sql_command = [cmd.strip() for cmd in sql_script.split(';') if cmd.strip()]
        for cmd in sql_command:
            cursor.execute(cmd)
            print('------Executed MYSQL commands-----')
        connection.commit()
    except Error as e:
        connection.rollback()
        raise Exception(f'-----Failed to create MySQL Schema: {e}-----') from e

def validate_mysql_schema(cursor):
    try:
        cursor.execute("SHOW TABLES")
        tables = [row[0] for row in cursor.fetchall()]
        print("Tables:", tables)

        required_tables = get_mysql_schema()['tables']

        for table in required_tables:
            if table not in tables:
                raise ValueError(f"Table does not exist: {table}")

        # Kiểm tra cấu trúc thay vì dữ liệu: bảng rỗng ngay sau khi tạo là hợp lệ.
        for table in required_tables:
            cursor.execute(f"SHOW KEYS FROM {table} WHERE Key_name = 'PRIMARY'")
            if not cursor.fetchall():
                raise ValueError(f"Table has no PRIMARY KEY: {table}")

        print('-----Validated schema in MySQL')


    except Error as e:
        raise Exception(f"MySQL error: {e}") from e

def create_redis_schema(client):

    try:
        client.flushdb() #drop db
        # client.set('user:1:login', 'GoogleCodeExporter')
        # client.set('user:1:gravatar_id', '')
        # client.set('user:1:avatar_url', 'https://avatars.githubusercontent.com/u/9614759?')
        # client.set('user:1:api_url', 'https://api.github.com/users/GoogleCodeExporter')
        # client.sadd('user_id', 'user:1')
        # print('------Added data into Redis--------')

    except Error as e:
        raise  Exception(f'------Failed to add data to Redis: {e}') from e

def validate_redis_schema(client):
    # Redis không có schema: chỉ kiểm tra kết nối, không phụ thuộc dữ liệu seed.
    if not client.ping():
        raise ValueError('-----Cannot reach Redis-----')

    print('------Validated schema in Redis------')
