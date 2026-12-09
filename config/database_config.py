
from dotenv import load_dotenv
from typing import Dict, Optional
import os
from dataclasses import dataclass


@dataclass
class DatabaseConfig:
    def validate(self) -> None:
        for key, val in self.__dict__.items():
            if val is None:
                raise ValueError(f"Missing config: {key}")

@dataclass
class MongoDBConfig(DatabaseConfig):
    uri: str
    db_name: str
    jar_path : Optional[str]
    collection : str

@dataclass
class MySQLConfig(DatabaseConfig):
    host: str
    port: int
    user: str
    password: str
    database: str
    jar_path : Optional[str]
    table : str
    stg_table: str

@dataclass
class RedisConfig(DatabaseConfig):
    host: str
    port: int
    user: str
    password: str
    database: str

def get_database_config() -> Dict[str, DatabaseConfig]:

    load_dotenv()

    config = {
        'mongodb': MongoDBConfig(**{
            'uri' : os.getenv('MONGO_URI'),
            'db_name' : os.getenv('MONGO_DB_NAME'),
            'jar_path': os.getenv('MONGO_JAR_PATH'),
            'collection' : 'github_users'
        }),

        'mysql': MySQLConfig(**{
            'host' : os.getenv('MYSQL_HOST'),
            'port' : os.getenv('MYSQL_PORT'),
            'user' : os.getenv('MYSQL_USER'),
            'password' : os.getenv('MYSQL_PASSWORD'),
            'database' : os.getenv('MYSQL_DATABASE'),
            'jar_path': os.getenv('MYSQL_JAR_PATH'),
            'table': 'github_users',
            'stg_table': 'github_users_stg'
    }),

        'redis': RedisConfig(**{
            'host' : os.getenv('REDIS_HOST'),
            'port' : os.getenv('REDIS_PORT'),
            'user' : os.getenv('REDIS_USER'),
            'password' :  os.getenv('REDIS_PASSWORD'),
            'database' : os.getenv('REDIS_DB'),
    })
        }

    # for key, val in config.items():
    #         val.validate()

    return config

def get_spark_config()-> Dict:
    db_config = get_database_config()
    """
                df.write\
            .format('jdbc')\
            .option('dbtable', table_name)\
            .option('url', jdbc_url)\
            .option('user', config['user'])\
            .option('password', config['password'])\
            .mode(mode)\
            .save()
    """

    return{
        'mysql':{
            'table': db_config['mysql'].table,
            'jdbc_url': f'jdbc:mysql://{db_config['mysql'].host}:{db_config['mysql'].port}/{db_config['mysql'].database}',
            'config': {
                'host': db_config['mysql'].host,
                'port': db_config['mysql'].port,
                'user': db_config['mysql'].user,
                'password': db_config['mysql'].password,
                'database': db_config['mysql'].database,
            },
            'stg_table': db_config['mysql'].stg_table

        },
        'mongodb':{
            'uri': db_config['mongodb'].uri,
            'db_name': db_config['mongodb'].db_name,
            'jar_path': db_config['mongodb'].jar_path,
            'collection': db_config['mongodb'].collection
        },

        'redis':{
            # Tên khóa trùng tham số RedisConnect(host, port, user, password, db_name)
            # để gọi RedisConnect(**cfg). Chỉ chứa str/int vì dict này được pickle sang executor.
            'config': {
                'host': db_config['redis'].host,
                'port': int(db_config['redis'].port),
                'user': db_config['redis'].user,
                'password': db_config['redis'].password,
                'db_name': int(db_config['redis'].database),
            },
        }
    }

# if __name__ == "__main__":
#     print(get_spark_config())