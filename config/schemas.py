from pathlib import Path

from pyspark.sql.types import ArrayType, BooleanType, IntegerType, LongType, StringType, StructField, StructType, TimestampType

ROOT = Path(__file__).resolve().parents[1]


def get_spark_schema():
    return StructType([
        StructField('id', StringType(), True),
        StructField('type', StringType(), True),
        StructField('actor', StructType([
            StructField('id', LongType(), True),
            StructField('login', StringType(), True),
            StructField('gravatar_id', StringType(), True),
            StructField('url', StringType(), True),
            StructField('avatar_url', StringType(), True)
        ]), True),
        StructField('repo', StructType([
            StructField('id', LongType(), True),
            StructField('name', StringType(), True),
            StructField('url', StringType(), True)
        ]), True),
        StructField('payload', StructType([
            StructField('action', StringType(), True),
            StructField('issue', StructType([
                StructField('url', StringType(), True),
                StructField('labels_url', StringType(), True),
                StructField('comments_url', StringType(), True),
                StructField('events_url', StringType(), True),
                StructField('html_url', StringType(), True),
                StructField('id', LongType(), True),
                StructField('number', IntegerType(), True),
                StructField('title', StringType(), True),
                StructField('user', StructType([
                    StructField('login', StringType(), True),
                    StructField('id', LongType(), True),
                    StructField('avatar_url', StringType(), True),
                    StructField('gravatar_id', StringType(), True),
                    StructField('url', StringType(), True),
                    StructField('html_url', StringType(), True),
                    StructField('followers_url', StringType(), True),
                    StructField('following_url', StringType(), True),
                    StructField('gists_url', StringType(), True),
                    StructField('starred_url', StringType(), True),
                    StructField('subscriptions_url', StringType(), True),
                    StructField('organizations_url', StringType(), True),
                    StructField('repos_url', StringType(), True),
                    StructField('events_url', StringType(), True),
                    StructField('received_events_url', StringType(), True),
                    StructField('type', StringType(), True),
                    StructField('site_admin', BooleanType(), True)
                ]), True),
                StructField('labels', ArrayType(StructType([
                    StructField('url', StringType(), True),
                    StructField('name', StringType(), True),
                    StructField('color', StringType(), True)
                ])), True),
                StructField('state', StringType(), True),
                StructField('locked', BooleanType(), True),
                StructField('assignee', StructType(), True),
                StructField('milestone', StructType(), True),
                StructField('comments', IntegerType(), True),
                StructField('created_at', TimestampType(), True),
                StructField('updated_at', TimestampType(), True),
                StructField('closed_at', TimestampType(), True),
                StructField('body', StringType(), True)
            ]), True),
            StructField('forkee', StructType([
                StructField('id', LongType(), True),
                StructField('name', StringType(), True),
                StructField('full_name', StringType(), True),
                StructField('owner', StructType([
                    StructField('id', LongType(), True),
                    StructField('type', StringType(), True)
                ]), True),
                StructField('private', BooleanType(), True),
                StructField('public', BooleanType(), True),
                StructField('fork', BooleanType(), True),
                StructField('description', StringType(), True),
                StructField('url', StringType(), True),
                StructField('html_url', StringType(), True),
                StructField('clone_url', StringType(), True),
                StructField('language', StringType(), True),
                StructField('default_branch', StringType(), True),
                StructField('size', IntegerType(), True),
                StructField('stargazers_count', IntegerType(), True),
                StructField('watchers_count', IntegerType(), True),
                StructField('forks_count', IntegerType(), True),
                StructField('open_issues_count', IntegerType(), True),
                StructField('created_at', TimestampType(), True),
                StructField('updated_at', TimestampType(), True),
                StructField('pushed_at', TimestampType(), True)
            ]), True)
        ]), True),
        StructField('public', BooleanType(), True),
        StructField('created_at', TimestampType(), True)
    ])


def get_mongo_schema():
    return {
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

def mongo_pk_field(collection_name):
    return "event_id" if collection_name == "github_fork_events" else "id"

def get_mysql_schema():
    return {
        'sql_file': ROOT / 'sql' / 'schema.sql',
        'tables': [
            'etl_batch_control',
            'github_events',
            'github_fork_events',
            'github_organizations',
            'github_repositories',
            'github_users',
            'github_users_stg'
        ],
    }


def get_redis_schema():
    # Mỗi actor là 1 Hash: key = github_user:<id>, field = 4 cột còn lại (id đã nằm trong key).
    table = 'github_user'
    return {
        'table': table,                     # tên "bảng" logic, dùng làm tiền tố key
        'key_prefix': f'{table}:',          # ghép với id: github_user:24532
        'key_pattern': f'{table}:*',        # pattern cho SCAN khi validate
        'id_set': f'index:{table}',         # Set chứa mọi id; cố ý KHÔNG bắt đầu bằng 'github_user:' để SCAN không đếm nhầm
        'pk': 'id',
        'fields': ['login', 'gravatar_id', 'avatar_url', 'api_url'],
    }

def get_debezium_user_schema():
    user = StructType([
        StructField('id', LongType(), True),
        StructField('login', StringType(), True),
        StructField('gravatar_id', StringType(), True),
        StructField('avatar_url', StringType(), True),
        StructField('api_url', StringType(), True),
    ])
    return StructType([
        StructField('op', StringType(), True),
        StructField('before', user, True),
        StructField('after', user, True),
    ])
                    # {
                    #   "before": {                          ← dòng TRƯỚC khi sửa
                    #     "id": 999999999,
                    #     "login": "test_cdc",
                    #     "gravatar_id": null,
                    #     ...
                    #   },
                    #   "after": {                           ← dòng SAU khi sửa
                    #     "id": 999999999,
                    #     "login": "test_cdc_v2",
                    #     "gravatar_id": null,
                    #     ...
                    #   },
                    #   "source": {                          ← thay đổi này lấy từ đâu
                    #     "connector": "mysql",
                    #     "db": "github_data",
                    #     "table": "github_users",
                    #     "file": "binlog.000015",
                    #     "pos": 1976,
                    #     ...
                    #   },
                    #   "transaction": null,
                    #   "op": "u",                           ← loại thao tác
                    #   "ts_ms": 1798446006115               ← lúc Debezium xử lý
                    # }