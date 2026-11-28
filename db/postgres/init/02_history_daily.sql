CREATE TABLE IF NOT EXISTS raw.history_daily (
    boardid text NOT NULL CHECK (boardid = 'TQBR'),
    tradedate date,
    shortname text,
    secid text,
    numtrades int, -- максимальное значени за апрель 2025 - 1'026'348
    value numeric, -- numeric выбран для хранения точных значений (как в источнике).
    open numeric, 
    low numeric, 
    high numeric, 
    legalcloseprice numeric, 
    waprice numeric, 
    close numeric, 
    volume bigint, -- max(volume) за апрель 2025 = 24'839'300'000. поэтому bigint.
    marketprice2 numeric,
    marketprice3 numeric,
    admittedquote numeric,  -- почти всегда приходит null. Но в ответе из ISS тип переменной указан как double 
    mp2valtrd numeric,
    marketprice3tradesvalue numeric,
    admittedvalue numeric,  -- почти всегда приходит null. Но в ответе из ISS тип переменной указан как double 
    waval numeric, -- в ответе из ISS тип переменной указан как double 
    tradingsession int,  -- приходит 3-ка
    currencyid text,
    trendclspr numeric, 
    trade_session_date date,
    loaded_at timestamptz not null default now(),
    PRIMARY KEY (tradedate, secid)
);