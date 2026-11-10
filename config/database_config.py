from dotenv import load_dotenv
from typing import Dict
import os
from dataclasses import dataclass

@dataclass
class DatabaseConfig:
    def validate(self) -> None:
        for key, val in self.__dict__.items():
            if val is None:
                raise ValueError(f"Missing config {key}")

@dataclass
class MongoDBConfig:
    uri: str
    db_name: str

@dataclass
class MySQLConfig:
    host: str
    port: str
    user: str
    password: str
    database: str

@dataclass
class RedisConfig:
    host: str
    port: str
    user: str
    password: str
    database: str

def get_database_config() -> Dict[str, DatabaseConfig]:

    load_dotenv()

    config = {
        'mongodb': {
            'uri': os.getenv('MONGO_URI'),
            'db_name': os.getenv('MONGO_DB_NAME')
        },

        'mysql':{
            'host': os.getenv('MYSQL_HOST'),
            'port': os.getenv('MYSQL_PORT'),
            'user': os.getenv('MYSQL_USER'),
            'password': os.getenv('MYSQL_PASSWORD'),
            'database': os.getenv('MYSQL_DATABASE')
        },

        'redis': {
            'host': os.getenv('REDIS_HOST'),
            'port': os.getenv('REDIS_PORT'),
            'user': os.getenv('REDIS_USER'),
            'password': os.getenv('REDIS_PASSWORD'),
            'database': os.getenv('REDIS_DB')
        }
    }

    return config