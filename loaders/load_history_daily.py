from collections import defaultdict
from decimal import Decimal

from loaders.iss import fetch_history, get_session, IssIntegrityError
from loaders.db import get_conn
import argparse
import sys
from datetime import date, datetime, timedelta, timezone
from psycopg import sql
from zoneinfo import ZoneInfo
from dataclasses import dataclass
from loaders.config import get_history_lookback_days, get_history_start_date
from loaders.load_state import (
    get_missing_dates,
    mark_date_success,
    mark_date_failed,
    create_run,
    finalize_run,
    get_recovery_dates,
    prepare_recovery,
)

DAILY_HISTORY_LOADER_NAME = "history_daily"
BIGINT_MAX = (1 << 63) - 1


@dataclass(frozen=True)
class LoadPlan:
    mode: str
    date_from: date
    date_to: date
    planned_dates: list[date]


def daterange(start: date, end: date, step=timedelta(days=1)):
    current = start
    while current <= end:
        yield current
        current += step


def build_load_plan(args: argparse.Namespace) -> LoadPlan:
    if args.date is not None:
        load_plan = LoadPlan("BACKFILL", args.date, args.date, [args.date])
    elif args.inc:
        lookback_days = get_history_lookback_days()
        date_to = datetime.now(ZoneInfo("Europe/Moscow")).date() - timedelta(days=1)
        date_from = date_to - timedelta(days=lookback_days)
        load_plan = LoadPlan(
            "INCREMENTAL", date_from, date_to, list(daterange(date_from, date_to))
        )
    elif args.backfill is not None:
        match len(args.backfill):
            case 0:
                date_from = get_history_start_date()
                date_to = datetime.now(ZoneInfo("Europe/Moscow")).date() - timedelta(
                    days=1
                )
                load_plan = LoadPlan(
                    "BACKFILL",
                    date_from,
                    date_to,
                    get_missing_dates(DAILY_HISTORY_LOADER_NAME, date_from, date_to),
                )
            case 2:
                date_from, date_to = args.backfill
                if args.missing_only:
                    load_plan = LoadPlan(
                        "BACKFILL",
                        date_from,
                        date_to,
                        get_missing_dates(
                            DAILY_HISTORY_LOADER_NAME, date_from, date_to
                        ),
                    )
                else:
                    load_plan = LoadPlan(
                        "BACKFILL",
                        date_from,
                        date_to,
                        list(daterange(date_from, date_to)),
                    )
            case _:
                raise ValueError(f"Непредвиденное кол-во аргументов backfill")
    else:
        raise NotImplementedError(f"Can't build plan for passed args")
    return load_plan


def parse_date(value) -> date:
    try:
        dt = date.fromisoformat(value)
        if dt > datetime.now(ZoneInfo("Europe/Moscow")).date():
            raise argparse.ArgumentTypeError(
                f"Дата не может быть больше текущей по МСК"
            )
        return dt
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"ожидаю дату в формате ГГГГ-ММ-ДД, получил {value!r}"
        )


def process_dates(run_id: int, planned_dates: list[date]) -> None:
    for dt in planned_dates:
        started_at = datetime.now(timezone.utc)
        try:
            load_day(run_id, dt, started_at)
        except Exception as e:
            error_message = f"{type(e).__name__}: {e}"
            mark_date_failed(run_id, dt, started_at, error_message)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="load_history_daily",
        description="Loading daily history from MOEX ISS into PostgreSQL",
    )
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--date",
        type=parse_date,
        help="Data export for a single trading date in YYYY-MM-DD format",
    )
    group.add_argument(
        "--backfill",
        nargs="*",
        type=parse_date,
        metavar="DATE",
        help="Date range for backfill",
    )
    group.add_argument(
        "--inc", action="store_true", help="Auto-incremental loading"
    )
    group.add_argument(
        "--rec", type=int, metavar="RUN_ID", help="Recovery after loading failure"
    )
    parser.add_argument(
        "--missing-only",
        action="store_true",
        help="Additional parameter `backfill <FROM> <TO> --missing-only` is for loading only missing data within a given date range",
    )
    args = parser.parse_args(argv)
    if args.backfill is not None:
        if len(args.backfill) not in (0, 2):
            parser.error("--backfill принимает либо 0, либо 2 даты")
        if len(args.backfill) == 2:
            start, end = args.backfill
            if start > end:
                parser.error("The backfill start date cannot be later than the end date")
    if args.missing_only and not (
        args.backfill is not None and len(args.backfill) == 2
    ):
        parser.error(
            "--missing-only is used only in conjunction with backfill <FROM> <TO>"
        )
    if args.rec is not None:
        if not 1 <= args.rec <= BIGINT_MAX:
            parser.error("--rec argument can't be less than 1 and more than 2**63-1")
    return args


def load_day(run_id: int, trade_date: date, started_at: datetime) -> None:
    res_text = ""
    with get_session() as session:
        res = fetch_history(session, trade_date, Decimal)
        if res["total"] == 0:
            with get_conn() as conn:
                with conn.transaction():
                    with conn.cursor() as cur:
                        mark_date_success(cur, run_id, trade_date, started_at, 0, 0)
            print(f"{trade_date}: получено 0 строк. Raw-данные не изменены")
            return
        res_text += f"{trade_date}: получено {len(res["data"])} строк."
        cols_indexes = {c.lower(): i for i, c in enumerate(res["columns"])}
        groups = defaultdict(int)
        for row in res["data"]:
            groups[(row[cols_indexes["tradedate"]], row[cols_indexes["secid"]])] += 1
        if len(groups) != len(res["data"]):
            error_msg = f"Число уникальных (TRADEDATE, SECID) меньше числа строк полученных из источника -> {len(groups)} < {len(res['data'])}\n. Дубли:\n"
            dups = [(key, count) for key, count in groups.items() if count > 1]
            for d in dups:
                error_msg += f"   {d[0]}:{d[1]} раз\n"
            raise IssIntegrityError(error_msg)
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "select c.column_name "
                    "from information_schema.columns c "
                    "where c.table_schema = 'raw' and c.table_name = 'history_daily' and c.column_name not in ('loaded_at') order by c.ordinal_position"
                )
                rows = cur.fetchall()
                agreed_cols = [r[0] for r in rows]
                if not agreed_cols:
                    raise ValueError("Не было найдено ни одной колонки")
        cols_absent = set(agreed_cols).difference(set(cols_indexes.keys()))
        if cols_absent:
            raise IssIntegrityError(f"В источнике нет колонок {list(cols_absent)}")
        new_cols = set(cols_indexes.keys()).difference(set(agreed_cols))
        if new_cols:
            print(f"В источнике есть колонки, которых нет в БД -> {list(new_cols)}")
        with get_conn() as conn:
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.execute(
                        "CREATE TEMP TABLE tmp_history_daily (LIKE raw.history_daily INCLUDING DEFAULTS) ON COMMIT DROP"
                    )
                    with cur.copy(
                        sql.SQL("COPY tmp_history_daily ({cols}) FROM STDIN").format(
                            cols=sql.SQL(", ").join(
                                [sql.Identifier(ac) for ac in agreed_cols]
                            )
                        )
                    ) as copy:
                        order = [cols_indexes[c] for c in agreed_cols]
                        for row in res["data"]:
                            corr_row = [row[i] for i in order]
                            copy.write_row(corr_row)
                    cur.execute(
                        """SELECT r.tradedate, r.secid
                        FROM raw.history_daily AS r
                        WHERE r.tradedate = %s                      
                        AND NOT EXISTS (                             
                            SELECT 1 FROM tmp_history_daily AS s
                            WHERE s.tradedate = r.tradedate AND s.secid = r.secid)""",
                        (trade_date,),
                    )
                    lost_rows = cur.fetchall()
                    res_text += f", из источника исчезли {len(lost_rows)} строк."
                    if lost_rows:
                        res_text += (
                            f" Ключи: {', '.join([str(lr) for lr in lost_rows])}\n"
                        )
                    # else:
                    #     res_text += "\n"
                    set_cols = [
                        ac for ac in agreed_cols if ac not in ("tradedate", "secid")
                    ]
                    upsert_sql = sql.SQL("""insert into raw.history_daily ({cols}) 
                        select {cols} 
                        from tmp_history_daily 
                        on conflict (tradedate, secid) do update 
                        set {set_cols},
                            loaded_at = now() 
                        where ({arr}) is distinct from ({excl_arr})""").format(
                        cols=sql.SQL(", ").join(
                            [sql.Identifier(ac) for ac in agreed_cols]
                        ),
                        set_cols=sql.SQL(", ").join(
                            [
                                sql.SQL("{} = {}").format(
                                    sql.Identifier(c),
                                    sql.SQL("EXCLUDED.{}").format(sql.Identifier(c)),
                                )
                                for c in set_cols
                            ]
                        ),
                        arr=sql.SQL(", ").join(
                            [
                                sql.SQL("raw.history_daily.{}").format(
                                    sql.Identifier(c)
                                )
                                for c in set_cols
                            ]
                        ),
                        excl_arr=sql.SQL(", ").join(
                            [
                                sql.SQL("EXCLUDED.{}").format(sql.Identifier(c))
                                for c in set_cols
                            ]
                        ),
                    )
                    cur.execute(upsert_sql)
                    rows_upserted = cur.rowcount
                    res_text += f", затронуто UPSERT {rows_upserted} строк"
                    mark_date_success(
                        cur, run_id, trade_date, started_at, res["total"], rows_upserted
                    )
    print(res_text)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.backfill is not None or args.date is not None or args.inc:
        load_plan = build_load_plan(args)
        if not load_plan.planned_dates:
            print("No dates to load")
            return 0
        run_id = create_run(
            DAILY_HISTORY_LOADER_NAME,
            load_plan.mode,
            load_plan.date_from,
            load_plan.date_to,
            load_plan.planned_dates,
        )
        planned_dates = load_plan.planned_dates
    elif args.rec is not None:
        run_id = args.rec
        planned_dates = get_recovery_dates(run_id, DAILY_HISTORY_LOADER_NAME)
        if not planned_dates:
            print("No dates to load")
        prepare_recovery(run_id, DAILY_HISTORY_LOADER_NAME)
    else:
        raise NotImplementedError(f"This args ({args}) are not implemented")
    print(f"Launching {run_id=}")
    process_dates(run_id, planned_dates)
    fin_status = finalize_run(run_id)
    if fin_status == "SUCCESS":
        return 0
    else:
        return 1


if __name__ == "__main__":
    sys.exit(main())
