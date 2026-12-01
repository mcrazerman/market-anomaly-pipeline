import requests
import time
import datetime
from pathlib import Path

BASE_URL = "https://iss.moex.com/iss"

RU_CA_FILE = Path(__file__).resolve().parent.parent / "certs" / "Russian_Trusted_Root_CA.cer"


class IssPaginationError(Exception):
    """Ошибка при пагинации данных ISS"""


class IssIntegrityError(Exception):
    """Ошибка договора с источником"""


def get_session():
    if not RU_CA_FILE.exists():
        raise FileNotFoundError(
            f"Файл сертификата минцифры не найден по пути {RU_CA_FILE}"
        )
    session_iss = requests.Session()
    session_iss.verify = str(RU_CA_FILE)
    return session_iss


def fetch_history_page(
    session: requests.Session, date: datetime.date, p_start: int = 0, parse_float=None
):
    resp = session.get(
        f"{BASE_URL}/history/engines/stock/markets/shares/boards/TQBR/securities.json",
        params={"date": date.strftime("%Y-%m-%d"), "start": p_start},
        timeout=(3.05, 30),
    )
    resp.raise_for_status()
    if parse_float is not None:
        payload = resp.json(parse_float=parse_float)
    else:
        payload = resp.json()
    history = payload["history"]
    columns = history["columns"]
    data = history["data"]
    crsr = payload["history.cursor"]
    crsr_data = dict(zip(crsr["columns"], crsr["data"][0]))
    page_size = crsr_data["PAGESIZE"]
    index = crsr_data["INDEX"]
    total = crsr_data["TOTAL"]
    return {
        "index": index,
        "total": total,
        "data": data,
        "columns": columns,
        "pagesize": page_size,
    }


def fetch_history(session: requests.Session, date: datetime.date, parse_float=None):
    start = 0
    index = None
    total = None
    data = []
    columns = []
    page_limit = 50
    page_count = 0

    while total is None or start < total:
        if page_count >= page_limit:
            raise IssPaginationError(f"Page limit {page_limit} was reached")
        fetch_res = fetch_history_page(session, date, start, parse_float)
        index = fetch_res["index"]
        if start != index:
            raise IssPaginationError(f"start != index => {start} != {index}")
        if columns == []:
            columns = fetch_res["columns"]
        elif columns != fetch_res["columns"]:
            raise IssPaginationError(f"Columns are changed between pages!")
        start = fetch_res["index"] + fetch_res["pagesize"]
        total = fetch_res["total"]
        data.extend(fetch_res["data"])
        page_count += 1
        time.sleep(0.2)

    if len(data) != total:
        raise IssPaginationError(f"Data not matches total => {len(data)} != {total}")
    return {"data": data, "columns": columns, "pages": page_count, "total": total}


def daterange(
    start: datetime.date, end: datetime.date, step=datetime.timedelta(days=1)
):
    current = start
    while current <= end:
        yield current
        current += step
