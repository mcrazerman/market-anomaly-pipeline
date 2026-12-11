from datetime import date

from loaders.db import get_conn


def get_missing_dates(loader_name: str, date_from: date, date_to: date) -> list[date]:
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
            )
            order by trade_date""",
                {
                    "date_from": date_from,
                    "date_to": date_to,
                    "loader_name": loader_name,
                },
            )
            rows = cur.fetchall()
            return [r[0] for r in rows]


def create_run(
    loader_name: str,
    mode: str,
    date_from: date,
    date_to: date,
    planned_dates: list[date],
) -> int:
    if not planned_dates:
        raise ValueError(f"planned_dates не может быть пустым")
    for dt in planned_dates:
        if not date_from <= dt <= date_to:
            raise ValueError(
                f"Дата {dt=} из planned_dates лежит за пределами диапазона [{date_from}; {date_to}]"
            )
    with get_conn() as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """insert into etl.load_runs (loader_name, mode, date_from, date_to)
                    values (%s, %s, %s, %s)
                    returning run_id""",
                    (loader_name, mode, date_from, date_to),
                )
                row = cur.fetchone()
                if row is None:
                    raise RuntimeError("Не удалось получить run_id")
                run_id = row[0]
                cur.executemany(
                    """insert into etl.load_run_dates (run_id, trade_date)
                    values (%s, %s)""",
                    [(run_id, dt) for dt in planned_dates],
                )
    return run_id
