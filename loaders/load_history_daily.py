from collections import defaultdict
from decimal import Decimal

from loaders.iss import fetch_history, get_session, IssIntegrityError
from loaders.db import get_conn
import argparse
import sys
from datetime import date, datetime
from psycopg import sql
from zoneinfo import ZoneInfo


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


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="load_history_daily",
        description="Загрузка дневной истории MOEX ISS в PostgreSQL",
    )
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--date",
        type=parse_date,
        help="Выгрузка за одну торговую дату в формате ГГГГ-ММ-ДД",
    )
    group.add_argument(
        "--backfill",
        nargs="*",
        type=parse_date,
        metavar="DATE",
        help="Диапазон дат для backfill",
    )
    group.add_argument(
        "--inc", action="store_true", help="Автоматическая инкрементальная загрузка"
    )
    group.add_argument(
        "--rec", type=str, metavar="RUN_ID", help="Восстановление после сбоя"
    )
    parser.add_argument(
        "--missing-only",
        action="store_true",
        help="Дополнительный параметр backfill <FROM> <TO> --missing-only для загрузки только пропущенных дата в рамках диапазона",
    )
    args = parser.parse_args(argv)
    if args.backfill is not None:
        if len(args.backfill) not in (0, 2):
            parser.error("--backfill принимает либо 0, либо 2 даты")
        if len(args.backfill) == 2:
            start, end = args.backfill
            if start > end:
                parser.error("Дата начала backfill не может быть больше даты конца")
    if args.missing_only and not (
            args.backfill is not None and len(args.backfill) == 2
        ):
            parser.error(
                "--missing-only используется только в связке c backfill <FROM> <TO>"
            )
    return args


def load_day(trade_date: date):
    res_text = ""
    with get_session() as session:
        res = fetch_history(session, trade_date, Decimal)
        if res["total"] == 0:
            print(f"{trade_date} пустой: TOTAL=0, нечего грузить")
            return
        res_text += f"Получено {len(res["data"])} строк.\n"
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
                    res_text += f"Из источника исчезли {len(lost_rows)} строк."
                    if lost_rows:
                        res_text += (
                            f" Ключи: {', '.join([str(lr) for lr in lost_rows])}\n"
                        )
                    else:
                        res_text += "\n"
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
                    res_text += f"Затронуто UPSERT {cur.rowcount} строк"
    print(res_text)


def main(argv: list[str] | None = None):
    res = parse_args(argv)
    # load_day(res.date)


if __name__ == "__main__":
    sys.exit(main())
