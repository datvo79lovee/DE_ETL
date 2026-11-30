from pyspark.sql.types import StructField, StringType, StructType, LongType, ArrayType, BooleanType, IntegerType, TimestampType

def get_schema():
    schemaFile = StructType([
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
    return schemaFile