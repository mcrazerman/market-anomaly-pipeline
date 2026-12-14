import psycopg
from psycopg.rows import RowFactory, TupleRow
import os
from dotenv import load_dotenv

load_dotenv()

class DBUpdateError(Exception):
    """Логическая ошибка обновления данных в БД"""

class DBIntegrityError(Exception):
    """Нарушение целостности данных"""



def get_conn(row_factory: RowFactory[TupleRow] | None = None) -> psycopg.Connection:
    return psycopg.connect(
        host=os.environ["PG_HOST"],
        port=os.environ.get("PG_PORT", "5432"),
        dbname=os.environ["PG_DB"],
        user=os.environ["PG_USER"],
        password=os.environ["PG_PASSWORD"],
        connect_timeout=10,
        application_name="moex_loader",
        autocommit=True,
    )
