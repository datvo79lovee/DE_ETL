from pathlib import  Path
from pymongo import ASCENDING
from mysql.connector import Error

def create_mongodb_schema(db):
    schemas = {
        "github_users": {
            "id": "long",
            "login": "string",
            "gravatar_id": "string",
            "avatar_url": "string",
            "api_url": "string",
            "html_url": "string",
            "user_type": "string",
            "site_admin": "bool"
        },

        "github_organizations": {
            "id": "long",
            "login": "string",
            "gravatar_id": "string",
            "avatar_url": "string",
            "api_url": "string"
        },

        "github_repositories": {
            "id": "long",
            "name": "string",
            "full_name": "string",
            "owner_id": "long",
            "owner_type": "string",
            "description": "string",
            "api_url": "string",
            "html_url": "string",
            "clone_url": "string",
            "language": "string",
            "is_fork": "bool",
            "is_private": "bool",
            "is_public": "bool",
            "default_branch": "string",
            "repo_size": "int",
            "stargazers_count": "int",
            "watchers_count": "int",
            "forks_count": "int",
            "open_issues_count": "int",
            "created_at": "date",
            "updated_at": "date",
            "pushed_at": "date"
        },

        "github_events": {
            "id": "long",
            "event_type": "string",
            "actor_id": "long",
            "repo_id": "long",
            "org_id": "long",
            "is_public": "bool",
            "created_at": "date"
        },

        "github_fork_events": {
            "event_id": "long",
            "forkee_id": "long"
        }
    }

    for collection_name, fields in schemas.items():
        #collection_name: github_fork_events
        properties = {
            field: {
                "bsonType": [bson_type, "null"]
            }
            for field, bson_type in fields.items()
        }
        '''
        property =
            {
                "event_id": {
                    "bsonType": ["long", "null"]
                },
                "forkee_id": {
                    "bsonType": ["string", "null"]
                }
            }
        '''
        # BIGINT PRIMARY KEY và NOT NULL
        required = (
            ["event_id", "forkee_id"]
            if collection_name == "github_fork_events"
            else ["id"]
        )

        ''' 
            "event_id": {
                "bsonType": ["long", "null"]
            }
            sau
            "event_id": {
                "bsonType": "long"
            }
        '''
        for field in required:
            properties[field] = {
                "bsonType": fields[field]
            }

        validator = {
            "$jsonSchema": {
                "bsonType": "object",
                "required": required,
                "properties": properties
            }
        }

        options = {
            "validator": validator,
            "validationLevel": "strict", #Kiểm tra các document được insert hoặc update.
            "validationAction": "error" #Từ chối thao tác ghi nếu không đáp ứng validator.
        }

        if collection_name not in db.list_collection_names():
            db.create_collection(
                collection_name,
                **options
            )
            print(f"Created: {collection_name}")

        else:
            db.command({
                "collMod": collection_name,
                **options
            })
            print(f"Updated: {collection_name}")

        # Mô phỏng PRIMARY KEY bằng unique index
        pk_field = (
            "event_id"
            if collection_name == "github_fork_events"
            else "id"
        )

        db[collection_name].create_index(
            [(pk_field, ASCENDING)],
            unique=True
        )

def validate_mongo_schema(db):
    user = db["github_users"].find_one()

    if user is not None:
        print("Validation passed:", user)
        return True
    else:
        print("Validation failed: No users found")
        return False

#MySQL
SQL_FILE_PATH = Path('../sql/schema.sql')

def create_mysql_db(connection, cursor, db_name):
    cursor.execute(f'DROP DATABASE IF EXISTS {db_name}')
    try:
        cursor.execute(f"CREATE DATABASE IF NOT EXISTS {db_name}")
        print(f"Database {db_name} created")
        with open(SQL_FILE_PATH, 'r') as file:
            sql_script = file.read()
        sql_command = [cmd.strip() for cmd in sql_script.split(';') if cmd.strip()]
        for cmd in sql_command:
            cursor.execute(cmd)
            print(f'------Executed MYSQL commands-----')
        connection.commit()
    except Error as e:
        connection.rollback()
        raise Exception(f'-----Failed to create MySQL Schema: {e}-----') from e

def validate_mysql_schema(cursor):
    try:
        cursor.execute("SHOW TABLES")
        tables = [row[0] for row in cursor.fetchall()]
        print("Tables:", tables)

        required_tables = [
            'github_events',
            'github_fork_events',
            'github_organizations',
            'github_repositories',
            'github_users'
            # ,'abc' neu muon kiem tra sai
        ]

        for table in required_tables:
            if table not in tables:
                raise ValueError(f"Table does not exist: {table}")

        cursor.execute("SELECT * FROM github_users")
        users = cursor.fetchall()

        if not users:
            raise ValueError("Table github_users is empty")
        else:
            print("Users:", users)

        print('-----Validated schema in MySQL')


    except Error as e:
        raise Exception(f"MySQL error: {e}") from e

def create_redis_schema(client):

    try:
        client.flushdb() #drop db
        client.set('user:1:login', 'GoogleCodeExporter')
        client.set('user:1:gravatar_id', '')
        client.set('user:1:avatar_url', 'https://avatars.githubusercontent.com/u/9614759?')
        client.set('user:1:api_url', 'https://api.github.com/users/GoogleCodeExporter')
        client.sadd('user_id', 'user:1')
        print('------Added data into Redis--------')

    except Error as e:
        raise  Exception(f'------Failed to add data to Redis: {e}') from e

def validate_redis_schema(client):

    check = 'user:1:login'
    if not client.get(check) ==  'GoogleCodeExporter':
        raise ValueError('-----Value login not found in Redis-----')

    if not client.sismember('user_id', 'user:1'):
        return ValueError('-----User not set in Redis-----')

    print('------Validated schema in Redis------')
