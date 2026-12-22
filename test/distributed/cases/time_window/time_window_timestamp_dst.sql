drop database if exists time_window_timestamp_dst;
create database time_window_timestamp_dst;
use time_window_timestamp_dst;

set @old_time_zone_time_window_timestamp_dst = @@time_zone;
set time_zone = 'America/New_York';

create table tw_dst_spring(event_ts timestamp(6), value int);
insert into tw_dst_spring values
  ('2026-03-08 01:30:00', 1),
  ('2026-03-08 03:30:00', 2);

select unix_timestamp(_wstart) as ws, unix_timestamp(_wend) as we, count(value) as n
from tw_dst_spring
interval(event_ts, 1, hour)
order by ws, we;

insert into tw_dst_spring values ('2026-03-08 03:01:00', 3), ('2026-03-08 03:41:00', 4);
select _wstart, _wend, min(event_ts) as first_ts, max(event_ts) as last_ts
from tw_dst_spring
interval(event_ts, 50, minute)
order by _wstart;

create table tw_dst_gap(k int, event_ts timestamp(6), value int);
insert into tw_dst_gap values
  (1, '2026-03-08 01:30:00', 1),
  (1, '2026-03-08 03:30:00', 2);

select _wstart, _wend, sum(value) as value_sum
from tw_dst_gap
group by k interval(event_ts, 2, hour)
order by _wstart;

select _wstart, _wend, sum(value) as value_sum
from tw_dst_gap
group by k interval(event_ts, 2, hour) gapfill(partition)
order by _wstart;

select _wstart, _wend, sum(value) as value_sum
from tw_dst_gap
where event_ts >= '2026-03-08 00:00:00'
  and event_ts < '2026-03-08 04:00:00'
group by k interval(event_ts, 1, hour) gapfill(partition)
order by _wstart, _wend;

select _wstart, _wend, sum(value) as value_sum
from tw_dst_gap
group by k interval(event_ts, 2, hour) sliding(1, hour)
order by _wstart;

select _wstart, _wend, sum(value) as value_sum
from tw_dst_gap
group by k interval(event_ts, 2, hour) sliding(1, hour) gapfill(partition)
order by _wstart;

create table tw_dst_day(k int, event_ts timestamp(6), value int);
insert into tw_dst_day values
  (1, '2026-03-08 00:00:00', 1),
  (1, '2026-03-09 00:00:00', 2);

select _wstart, _wend, sum(value) as value_sum
from tw_dst_day
group by k interval(event_ts, 1, day)
order by _wstart;

select _wstart, _wend, sum(value) as value_sum
from tw_dst_day
group by k interval(event_ts, 1, day) gapfill(partition)
order by _wstart;

set time_zone = '+00:00';
create table tw_dst_fall(event_ts timestamp(6), value int);
insert into tw_dst_fall values
  ('2026-11-01 05:30:00', 1),
  ('2026-11-01 06:30:00', 2);

set time_zone = 'America/New_York';

select unix_timestamp(_wstart) as ws, unix_timestamp(_wend) as we, count(value) as n
from tw_dst_fall
interval(event_ts, 1, hour)
order by ws, we;

set time_zone = '+00:00';
create table tw_dst_fall_gap(k int, event_ts timestamp(6), value int);
insert into tw_dst_fall_gap values
  (1, '2026-11-01 05:30:00', 1),
  (1, '2026-11-01 06:30:00', 2);
set time_zone = 'America/New_York';

select _wstart, _wend, sum(value) as value_sum
from tw_dst_fall_gap
group by k interval(event_ts, 1, hour) gapfill(partition)
order by _wstart, _wend;

select _wstart, _wend, sum(value) as value_sum
from tw_dst_fall_gap
where event_ts >= '2026-11-01 00:00:00'
  and event_ts < '2026-11-01 03:00:00'
group by k interval(event_ts, 1, hour) gapfill(partition)
order by _wstart, _wend;

create table tw_dst_day_fall(k int, event_ts timestamp(6), value int);
insert into tw_dst_day_fall values
  (1, '2026-11-01 04:00:00', 1),
  (1, '2026-11-02 05:00:00', 2);

select _wstart, _wend, sum(value) as value_sum
from tw_dst_day_fall
group by k interval(event_ts, 1, day)
order by _wstart;

select _wstart, _wend, sum(value) as value_sum
from tw_dst_day_fall
group by k interval(event_ts, 1, day) gapfill(partition)
order by _wstart;

set time_zone = '+00:00';
create table tw_dst_fold_45(k int, event_ts timestamp(6), value int);
insert into tw_dst_fold_45 values
  (1, '2026-11-01 06:00:00', 1),
  (1, '2026-11-01 06:30:00', 2);
set time_zone = 'America/New_York';

select unix_timestamp(_wstart) as ws, unix_timestamp(_wend) as we, sum(value) as value_sum
from tw_dst_fold_45
group by k interval(event_ts, 45, minute)
order by ws, we;

select unix_timestamp(_wstart) as ws, unix_timestamp(_wend) as we, sum(value) as value_sum
from tw_dst_fold_45
group by k interval(event_ts, 45, minute) gapfill(partition)
order by ws, we;

set time_zone = '+00:00';
drop table tw_dst_fold_45;

set time_zone = '+00:00';
create table tw_lord_howe_fold(event_ts timestamp(6), value int);
insert into tw_lord_howe_fold values
  ('2026-04-04 14:30:00', 1),
  ('2026-04-04 14:35:00', 2);

set time_zone = 'Australia/Lord_Howe';

select unix_timestamp(_wstart) as ws, unix_timestamp(_wend) as we, count(value) as n
from tw_lord_howe_fold
interval(event_ts, 5, minute)
order by ws, we;

set time_zone = '+00:00';
create table tw_lord_howe_fold_gap(k int, event_ts timestamp(6), value int);
insert into tw_lord_howe_fold_gap values
  (1, '2026-04-04 14:30:00', 1),
  (1, '2026-04-04 14:35:00', 2);
set time_zone = 'Australia/Lord_Howe';

select unix_timestamp(_wstart) as ws, unix_timestamp(_wend) as we, sum(value) as value_sum
from tw_lord_howe_fold_gap
group by k interval(event_ts, 5, minute) gapfill(partition)
order by ws, we;

-- Sparse skipping must retain the first matching slide after a clock jump.
set time_zone = 'America/New_York';
create table tw_sparse(ts timestamp(6), n int);
insert into tw_sparse values ('2026-03-08 00:22:00', 82), ('2026-03-08 07:27:00', 447);
select _wstart, _wend, sum(n) as total from tw_sparse
interval(ts, 45, minute) sliding(30, minute) order by _wstart;

-- The collapsed 03:00 start and the 03:10 start both contain 03:35.
truncate table tw_sparse;
insert into tw_sparse values ('2026-03-07 20:40:00', 1), ('2026-03-08 03:35:00', 2);
select _wstart, _wend, sum(n) as total from tw_sparse
interval(ts, 55, minute) sliding(30, minute) order by _wstart;

-- The second 01:05 during a fold must still belong to a slide.
set time_zone = '+00:00';
insert into tw_sparse values ('2026-11-01 03:00:00', 1), ('2026-11-01 06:05:00', 2);
set time_zone = 'America/New_York';
select unix_timestamp(_wstart) as ws, unix_timestamp(_wend) as we, sum(n) as total
from tw_sparse where ts >= '2026-10-31 22:00:00'
interval(ts, 40, minute) sliding(30, minute) order by ws;

-- A half-hour jump must not split a pre-aggregated group across a boundary.
set time_zone = '+00:00';
create table tw_slide(ts timestamp(6), n int);
insert into tw_slide select date_add('2026-10-03 12:00:00', interval result minute), result
from generate_series(0, 479) g;
set time_zone = 'Australia/Lord_Howe';
select _wstart, _wend, min(ts) as first_ts, max(ts) as last_ts, count(*) as n
from tw_slide interval(ts, 90, minute) sliding(45, minute) order by _wstart;

-- Both bounds may be outside the TIMESTAMP domain, even for non-NULL keys.
set time_zone = '+00:00';
create table tw_limits(ts timestamp(6) not null);
insert into tw_limits values ('1970-01-01 00:00:01'), ('9999-12-31 23:59:59');
create table tw_boundaries as select _wstart as ws, _wend as we, count(*) as n
from tw_limits interval(ts, 1, minute);
select ws, we, n from tw_boundaries order by ws;

create table tw_dt_limit(ts datetime(6) not null);
insert into tw_dt_limit values ('9999-12-31 23:59:59');
select _wstart, _wend, count(*) as n from tw_dt_limit interval(ts, 1, minute);
select _wstart, _wend, count(*) as n from tw_dt_limit interval(ts, 1, minute) sliding(30, second) order by _wstart;

set time_zone = @old_time_zone_time_window_timestamp_dst;
drop database time_window_timestamp_dst;
