from decimal import Decimal

from loaders.iss import fetch_history, get_session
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
            print(f"{trade_date} empty: TOTAL=0, nothing to load")
            return
        cols_indexes = {c:i for i, c in enumerate(res["columns"])}
        set([(row[cols_indexes["TRADEDATE"]]) for row in res["data"]])        


def main(argv=None):
    res = parse_args()
    # print(res.date)
    load_day(res.date)


if __name__ == "__main__":
    sys.exit(main())
