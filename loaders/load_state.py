from datetime import date, datetime

from loaders.db import get_conn

from psycopg import Cursor


class UpdateError(Exception):
    """Логическая ошибка обновления данных в БД"""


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


def mark_date_success(
    cur: Cursor,
    run_id: int,
    trade_date: date,
    started_at: datetime,
    rows_fetched: int,
    rows_affected: int,
) -> None:
    cur.execute(
        """update etl.load_run_dates lrd 
        set status = 'SUCCESS',
            started_at = %s,
            finished_at = clock_timestamp(),
            rows_fetched = %s,
            rows_affected = %s,
            error_message = null
        where lrd.run_id = %s
            and lrd.trade_date = %s
            and lrd.status in ('PENDING', 'FAILED')""",
        (started_at, rows_fetched, rows_affected, run_id, trade_date),
    )
    if cur.rowcount != 1:
        raise UpdateError(
            f"Failed to update load date status "
            f"{run_id=}, {trade_date=}, rowcount={cur.rowcount}"
        )


def mark_date_failed(
    run_id: int, trade_date: date, started_at: datetime, error_message: str
) -> None:
    with get_conn() as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """update etl.load_run_dates lrd 
                    set status = 'FAILED',
                        started_at = %s,
                        finished_at = clock_timestamp(),
                        rows_fetched = null,
                        rows_affected = null,
                        error_message = %s
                    where lrd.run_id = %s
                        and lrd.trade_date = %s 
                        and lrd.status in ('FAILED', 'PENDING')""",
                    (started_at, error_message, run_id, trade_date),
                )
                if cur.rowcount != 1:
                    raise UpdateError(
                        f"Failed to update load date status "
                        f"{run_id=}, {trade_date=}, rowcount={cur.rowcount}"
                    )
