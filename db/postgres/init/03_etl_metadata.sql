create schema if not exists etl;

create table etl.load_runs(
	run_id bigint generated always as identity primary key,
	loader_name text not null,
	mode text not null check (mode in ('BACKFILL','INCREMENTAL','FULL')), 
	date_from date,
	date_to date,
	started_at timestamptz not null default now(),
	finished_at timestamptz, -- проставляется когда загрузка завершена
	status text not null check (status in ('FAILED', 'SUCCESS', 'RUNNING')) default 'RUNNING',
	
	constraint etl_load_runs_finished_at_check check ((status='RUNNING' and finished_at is null) or (status in ('SUCCESS','FAILED') and finished_at is not null)),
	constraint etl_load_runs_started_at_finished_at_check check (started_at<=finished_at),
	constraint etl_load_runs_date_from_date_to_check check (date_from <= date_to),
	constraint etl_load_runs_date_from_date_to_mode_check check ((mode in ('BACKFILL', 'INCREMENTAL') and date_from is not null and date_to is not null) or (mode='FULL' and date_from is null and date_to is null))
);

create table etl.load_run_dates(
	run_id bigint references etl.load_runs (run_id) on delete restrict,
	trade_date date,
	status text not null check (status in ('FAILED', 'SUCCESS', 'PENDING')) default 'PENDING',
	started_at timestamptz,
	finished_at timestamptz,
	rows_fetched integer check (rows_fetched>=0),
	rows_affected integer check (rows_affected>=0),
	error_message text,
	primary key (run_id, trade_date),
	
	constraint etl_load_run_dates_started_at_finished_at_check check (started_at<=finished_at),
	constraint etl_load_run_dates_rows_count_check check (rows_affected<=rows_fetched),
	constraint etl_load_run_dates_status_vars_check check (
		(status='PENDING' and started_at is null and finished_at is null and rows_fetched is null and rows_affected is null and error_message is null) 
		or (status = 'SUCCESS' and started_at is not null and finished_at is not null and rows_fetched is not null and rows_affected is not null and error_message is null)
		or (status = 'FAILED' and started_at is not null and finished_at is not null and rows_fetched is null and rows_affected is null and error_message is not null)
		)
);


create view etl.loaded_dates as
select distinct on (lr.loader_name, rd.trade_date)
    lr.loader_name,
    rd.trade_date,
    rd.run_id as last_run_id, 
    rd.finished_at AS last_success_at,
    rd.rows_fetched, 
    rd.rows_affected
from etl.load_run_dates rd
join etl.load_runs lr on lr.run_id = rd.run_id
where rd.status = 'SUCCESS'
order by lr.loader_name, rd.trade_date, rd.finished_at desc, rd.run_id desc;

