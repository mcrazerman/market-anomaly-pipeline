import psycopg
import os
from dotenv import load_dotenv

load_dotenv()

DSN = f"host={os.getenv("PG_HOST")} port={os.getenv("PG_PORT")} dbname={os.getenv("PG_DB")} user={os.getenv("PG_USER")} password={os.getenv("PG_PASSWORD")}"  # строка подключения


def get_conn() -> psycopg.Connection:
    return psycopg.connect(
        host=os.environ["PG_HOST"],
        port=os.environ.get("PG_PORT", "5432"),
        dbname=os.environ["PG_DB"],
        user=os.environ["PG_USER"],
        password=os.environ["PG_PASSWORD"],
        connect_timeout=10,
        application_name="moex_loader",
        autocommit=True
    )
