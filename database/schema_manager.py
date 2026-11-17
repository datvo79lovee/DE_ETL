import collections

from pymongo import ASCENDING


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