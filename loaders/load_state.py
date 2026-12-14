from datetime import date, datetime

from loaders.db import get_conn, DBIntegrityError, DBUpdateError, DBEmptyCursorError

from psycopg import Cursor
from psycopg.rows import dict_row


class RecoveryError(Exception):
    """Ошибка восстановления загрузки данных"""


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
        raise DBUpdateError(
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
                    raise DBUpdateError(
                        f"Failed to update load date status "
                        f"{run_id=}, {trade_date=}, rowcount={cur.rowcount}"
                    )


def finalize_run(run_id: int) -> str:
    with get_conn() as conn:
        with conn.transaction():
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    """select count(*) as dates_cnt,
                        count(*) filter (where lrd.status='SUCCESS') as dates_success_cnt
                    from etl.load_run_dates lrd 
                    where lrd.run_id = %s""",
                    (run_id,),
                )
                counts = cur.fetchone()
                if counts is None:
                    raise DBIntegrityError("Failed to retrieve load run statistics")
                if counts["dates_cnt"] == 0:
                    raise DBIntegrityError(
                        f"Для {run_id=} отсутствуют записи в таблице etl.load_run_dates"
                    )
                load_status = (
                    "SUCCESS"
                    if counts["dates_cnt"] == counts["dates_success_cnt"]
                    else "FAILED"
                )
                cur.execute(
                    """update etl.load_runs lr 
                    set status = %s,
                        finished_at = clock_timestamp()
                    where lr.run_id = %s
                        and lr.status = 'RUNNING'""",
                    (load_status, run_id),
                )
                if cur.rowcount != 1:
                    raise DBUpdateError(
                        f"Для {run_id=} не удалось обновить запись в журнале etl.load_runs"
                    )
    return load_status


def get_recovery_dates(
    run_id: int,
    loader_name: str,
) -> list[date]:
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """select loader_name, status
                from etl.load_runs lr
                where lr.run_id = %s""",
                (run_id,),
            )
            res = cur.fetchone()
            if res is None:
                raise RecoveryError(f"В журнале нет записи c {run_id=}")
            elif res[0] != loader_name:
                raise RecoveryError(
                    f"Recovery rejected, {run_id=}, expected loader={loader_name}, actual loader=({res[0]})"
                )
            elif res[1] == "SUCCESS":
                raise RecoveryError(f"Данный запуск не требует восстановления")
            else:

                cur.execute(
                    """select lrd.trade_date 
                    from etl.load_run_dates lrd 
                    where lrd.run_id = %s
                        and lrd.status in ('PENDING','FAILED')
                    order by lrd.trade_date""",
                    (run_id,),
                )
                res = cur.fetchall()
                return [row[0] for row in res]


def prepare_recovery(run_id: int, loader_name: str) -> None:
    with get_conn() as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """update etl.load_runs lr 
                    set status = 'RUNNING',
                        finished_at = null 
                    where lr.run_id = %s
                        and lr.loader_name = %s
                        and lr.status in ('RUNNING', 'FAILED')""",
                    (run_id, loader_name),
                )
                if cur.rowcount != 1:
                    raise DBUpdateError(
                        f"Failed to prepare recovery: {run_id=}, {loader_name=}, rowcount={cur.rowcount}"
                    )
