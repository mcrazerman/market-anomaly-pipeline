from collections import defaultdict
from decimal import Decimal

from loaders.iss import fetch_history, get_session, IssIntegrityError
from loaders.db import get_conn
import argparse
import sys
from datetime import date

# def load_day(date:str):
#     res = fetch_history()


def parse_date(value) -> date:
    try:
        return date.fromisoformat(value)
    except:
        raise argparse.ArgumentTypeError(f"ожидаю дату ГГГГ-ММ-ДД, получил {value!r}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="load_history_daily",
        description="Загрузка дневной истории MOEX ISS в PostgreSQL",
    )
    parser.add_argument(
        "--date",
        type=parse_date,
        required=True,
        help="торговая дата в формате ГГГГ-ММ-ДД",
    )
    return parser.parse_args(argv)


def load_day(trade_date: date):
    with get_session() as session:
        res = fetch_history(session, trade_date, Decimal)
        if res["total"] == 0:
            print(f"{trade_date} пустой: TOTAL=0, нечего грузить")
            return
        cols_indexes = {c: i for i, c in enumerate(res["columns"])}
        groups = defaultdict(int)
        for row in res["data"]:
            groups[(row[cols_indexes["TRADEDATE"]], row[cols_indexes["SECID"]])] += 1
        if len(groups) != len(res["data"]):
            raise IssIntegrityError(
                f"Число уникальных (TRADEDATE, SECID) меньше числа строк полученных из источника -> {len(groups)} < {len(res['data'])}"
            )
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "select c.column_name "
                    "from information_schema.columns c "
                    "where c.table_schema = 'raw' and c.table_name = 'history_daily' and c.column_name  not in ('loaded_at') order by c.ordinal_position"
                )
                rows = cur.fetchall()
                print("Hello world!")
        # print(f"{trade_date} loaded: received={n_rows}, upserted={rowcount}, missing={n_missing}")  # итог загрузки: три числа из задания


def main(argv=None):
    # res = parse_args()
    # load_day(res.date)
    load_day(date(2026, 11, 16))


if __name__ == "__main__":
    sys.exit(main())
