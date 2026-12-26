create table if not exists source (suffix text not null);          -- một dòng: hậu tố topic đang nạp
create table if not exists kafka_offsets (topic text primary key, next_offset bigint not null);
create table if not exists ships (mmsi bigint primary key, name text, ship_type int);
create table if not exists ports (locode text primary key, name text);
create table if not exists events (
    event_id text primary key, revision int not null, stay_id text, mmsi bigint not null, kind text not null,
    event_time timestamptz not null, detected_time timestamptz not null, locode text, area text,
    lat double precision, lon double precision, start_known boolean not null, experimental boolean not null,
    config_hash text not null
);
create index if not exists events_time on events (event_time);
create index if not exists events_ship on events (mmsi, event_time desc);
create table if not exists alerts (
    alert_id text primary key, kind text not null, status text not null, mmsi bigint not null, port_call_id bigint,
    locode text, target_time timestamptz not null, alert_time timestamptz not null, notify boolean not null
);
create table if not exists daily_quality (
    day date, kind text, experimental boolean, hits int, missed int, excluded int, extra int, extra_to_check int,
    recall double precision, within_5_min int, within_10_min int, median_diff_minutes double precision,
    median_detect_minutes double precision, primary key (day, kind)
);
-- Grafana chỉ được đọc
do $$ begin
    if not exists (select from pg_roles where rolname = 'grafana_ro') then
        create role grafana_ro login password 'grafana_ro';
    end if;
end $$;
grant select on all tables in schema public to grafana_ro;
