from datetime import date

from loaders.db import get_conn


def get_missing_dates(loader_name: str, date_from: date, date_to: date) -> list[date]:
    if date_from > date_to:
        raise Exception(f"Параметр {date_from=} не может быть больше {date_to=}")
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
            with calendar as (
                select generate_series(%(date_from)s::date, %(date_to)s::date, interval '1 day')::date as day
            )
            select c.day as trade_date
            from calendar c
            where not exists (
                select 1
                from etl.loaded_dates ld 
                where ld.loader_name = %(loader_name)s
                    and ld.trade_date = c.day
            order by trade_date
            )""",
                {
                    "date_from": date_from,
                    "date_to": date_to,
                    "loader_name": loader_name,
                },
            )
            rows = cur.fetchall()
            return [r[0] for r in rows]
