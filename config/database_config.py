
from dotenv import load_dotenv
from typing import Dict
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

@dataclass
class MySQLConfig(DatabaseConfig):
    host: str
    port: int
    user: str
    password: str
    database: str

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
            'db_name' : os.getenv('MONGO_DB_NAME')
        }),

        'mysql': MySQLConfig(**{
            'host' : os.getenv('MYSQL_HOST'),
            'port' : os.getenv('MYSQL_PORT'),
            'user' : os.getenv('MYSQL_USER'),
            'password' : os.getenv('MYSQL_PASSWORD'),
            'database' : os.getenv('MYSQL_DATABASE')
    }),

        'redis': RedisConfig(**{
            'host' : os.getenv('REDIS_HOST'),
            'port' : os.getenv('REDIS_PORT'),
            'user' : os.getenv('REDIS_USER'),
            'password' :  os.getenv('REDIS_PASSWORD'),
            'database' : os.getenv('REDIS_DB')
    })
        }

    for key, val in config.items():
            val.validate()

    return config

get_database_config()