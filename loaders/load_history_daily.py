from loaders.iss import fetch_history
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


if __name__ == "__main__":
    print("Hello world!")
