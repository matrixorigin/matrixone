drop database if exists fill_value_no_null_33651;
create database fill_value_no_null_33651;
use fill_value_no_null_33651;

-- Complete windows take the no-NULL FILL(VALUE) path and match the exact control.
create table complete_metrics (ts timestamp primary key, v bigint not null);
insert into complete_metrics values
  ('2026-01-01 00:00:00', 1),
  ('2026-01-01 00:00:01', 2),
  ('2026-01-01 00:00:02', 3),
  ('2026-01-01 00:00:03', 4);
select _wstart, max(v) from complete_metrics interval(ts, 1, second) fill(value, 0) order by _wstart;
select _wstart, max(v) from complete_metrics interval(ts, 1, second) order by _wstart;

-- Real buckets with all-NULL aggregate inputs still copy and replace those values.
create table missing_metrics (ts timestamp primary key, v bigint);
insert into missing_metrics values
  ('2026-01-01 00:00:00', 1),
  ('2026-01-01 00:00:01', 2),
  ('2026-01-01 00:00:02', null),
  ('2026-01-01 00:00:03', null),
  ('2026-01-01 00:00:04', 3),
  ('2026-01-01 00:00:05', 4);
select _wstart, max(v) from missing_metrics interval(ts, 1, second) fill(value, 0) order by _wstart;
select _wstart, max(v) from missing_metrics interval(ts, 1, second) order by _wstart;

drop database fill_value_no_null_33651;
