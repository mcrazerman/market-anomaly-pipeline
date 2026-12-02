from collections import defaultdict
from decimal import Decimal

from loaders.iss import fetch_history, get_session, IssIntegrityError
from loaders.db import get_conn
import argparse
import sys
from datetime import date
from psycopg import sql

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
                        WHERE r.tradedate = %(d)s                      
                        AND NOT EXISTS (                             
                            SELECT 1 FROM tmp_history_daily AS s
                            WHERE s.tradedate = r.tradedate AND s.secid = r.secid)""",
                        {"d": trade_date.isoformat()},
                    )
                    lost_rows = cur.fetchall()
                    if lost_rows:
                        res_text += f"Из источника исчезли {len(lost_rows)} строк. Ключи: {', '.join([str(lr) for lr in lost_rows])}\n"
                    cur.execute(
                        """insert into raw.history_daily (boardid, tradedate, shortname, secid, numtrades, value, open, low, high, legalcloseprice, waprice, close, volume, marketprice2, marketprice3, admittedquote, mp2valtrd, marketprice3tradesvalue, admittedvalue, waval, tradingsession, currencyid, trendclspr, trade_session_date)
                        select boardid, tradedate, shortname, secid, numtrades, value, open, low, high, legalcloseprice, waprice, close, volume, marketprice2, marketprice3, admittedquote, mp2valtrd, marketprice3tradesvalue, admittedvalue, waval, tradingsession, currencyid, trendclspr, trade_session_date
                        from tmp_history_daily
                        on conflict (tradedate, secid) do update
                        set boardid = EXCLUDED.boardid,
                        shortname = EXCLUDED.shortname,
                        numtrades = EXCLUDED.numtrades,
                        value = EXCLUDED.value,
                        open = EXCLUDED.open,
                        low = EXCLUDED.low,
                        high = EXCLUDED.high,
                        legalcloseprice = EXCLUDED.legalcloseprice,
                        waprice = EXCLUDED.waprice,
                        close = EXCLUDED.close,
                        volume = EXCLUDED.volume,
                        marketprice2 = EXCLUDED.marketprice2,
                        marketprice3 = EXCLUDED.marketprice3,
                        admittedquote = EXCLUDED.admittedquote,
                        mp2valtrd = EXCLUDED.mp2valtrd,
                        marketprice3tradesvalue = EXCLUDED.marketprice3tradesvalue,
                        admittedvalue = EXCLUDED.admittedvalue,
                        waval = EXCLUDED.waval,
                        tradingsession = EXCLUDED.tradingsession,
                        currencyid = EXCLUDED.currencyid,
                        trendclspr = EXCLUDED.trendclspr,
                        trade_session_date = EXCLUDED.trade_session_date,
                        loaded_at = now()
                        where (raw.history_daily.boardid, raw.history_daily.shortname, raw.history_daily.numtrades, raw.history_daily.value, raw.history_daily.open, raw.history_daily.low, raw.history_daily.high, raw.history_daily.legalcloseprice, raw.history_daily.waprice, raw.history_daily.close, raw.history_daily.volume, raw.history_daily.marketprice2, raw.history_daily.marketprice3, raw.history_daily.admittedquote, raw.history_daily.mp2valtrd, raw.history_daily.marketprice3tradesvalue, raw.history_daily.admittedvalue, raw.history_daily.waval, raw.history_daily.tradingsession, raw.history_daily.currencyid, raw.history_daily.trendclspr, raw.history_daily.trade_session_date) is distinct from (EXCLUDED.boardid, EXCLUDED.shortname, EXCLUDED.numtrades, EXCLUDED.value, EXCLUDED.open, EXCLUDED.low, EXCLUDED.high, EXCLUDED.legalcloseprice, EXCLUDED.waprice, EXCLUDED.close, EXCLUDED.volume, EXCLUDED.marketprice2, EXCLUDED.marketprice3, EXCLUDED.admittedquote, EXCLUDED.mp2valtrd, EXCLUDED.marketprice3tradesvalue, EXCLUDED.admittedvalue, EXCLUDED.waval, EXCLUDED.tradingsession, EXCLUDED.currencyid, EXCLUDED.trendclspr, EXCLUDED.trade_session_date)"""
                    )
                    res_text += f"Затронуто UPSERT {cur.rowcount} строк"
                    # for row in cur.execute("SELECT * FROM tmp_history_daily"):
                    #     print(row)
    print(res_text)
    # print(f"{trade_date} loaded: received={n_rows}, upserted={rowcount}, missing={n_missing}")  # итог загрузки: три числа из задания


def main(argv=None):
    res = parse_args()
    # load_day(res.date)
    load_day(res.date)


if __name__ == "__main__":
    sys.exit(main())
