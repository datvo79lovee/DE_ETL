from bson import Int64
from database.schema_manager import validate_mongo_schema, create_mongodb_schema
from database.mongodb_connection import MongoDBConnect
from config.database_config import get_database_config

def main():
    mongoConfig = get_database_config()['mongodb']
    user = {
        "id": Int64(1),
        "login": "GoogleCodeExporter",
        "gravatar_id": "",
        "avatar_url": "https://avatars.githubusercontent.com/u/9614759?",
        "api_url": "https://api.github.com/users/GoogleCodeExporter"
        }
    with MongoDBConnect(mongoConfig.uri, mongoConfig.db_name) as db:
        create_mongodb_schema(db)
        validate_mongo_schema(db)

        result = db['github_users'].insert_one(user)
        print(result.inserted_id)
        validate_mongo_schema(db)

if __name__ == '__main__':
    main()