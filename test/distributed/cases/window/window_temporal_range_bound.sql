-- issue #27350: an out-of-domain temporal RANGE bound is an unreachable
-- search key, not a row-value conversion error.
drop database if exists window_temporal_range_bound;
create database window_temporal_range_bound;
use window_temporal_range_bound;

create table t(id int primary key, d date, dt datetime(6), v int);
insert into t values
  (1, null, null, 1),
  (2, null, null, 2),
  (3, '1000-01-01', '1000-01-01 00:00:00.000000', 10),
  (4, '1000-01-02', '1000-01-02 00:00:00.000000', 20),
  (5, '2024-01-01', '2024-01-01 12:00:00.000000', 30),
  (6, '9999-12-30', '9999-12-30 23:59:59.999999', 40),
  (7, '9999-12-31', '9999-12-31 23:59:59.999999', 50);

-- ASC maximum FOLLOWING: rows 6 and 7 exercise an exact-domain and an
-- out-of-domain upper search key; NULL keys remain a peer group.
select id, d, sum(v) over (
         order by d
         range between current row and interval 1 year following
       ) as s
from t
order by d, id;

select id, dt, sum(v) over (
         order by dt
         range between current row and interval 1 day following
       ) as s
from t
order by dt, id;

-- DESC FOLLOWING reverses the arithmetic direction.
select id, d, sum(v) over (
         order by d desc
         range between current row and interval 1 year following
       ) as s
from t
order by d desc, id;

select id, dt, sum(v) over (
         order by dt desc
         range between current row and interval 1 day following
       ) as s
from t
order by dt desc, id;

-- Minimum-value PRECEDING and interior controls.
select id, d, sum(v) over (
         order by d
         range between interval 1 year preceding and current row
       ) as s
from t
order by d, id;

select id, dt, sum(v) over (
         order by dt
         range between interval 1 day preceding and current row
       ) as s
from t
order by dt, id;

-- TIME uses its MySQL column domain while TIMESTAMP uses its own endpoint.
create table temporal_time_timestamp_bound(id int primary key, tm time(6), ts timestamp(6), v int);
insert into temporal_time_timestamp_bound values
  (1, '838:59:58.999998', '9999-12-30 23:59:59.999999', 40),
  (2, '838:59:58.999999', '9999-12-31 23:59:59.999999', 50);

-- Keep TIME as the ordering key without returning it to the client.
select id, sum(v) over (
         order by tm
         range between current row and interval 1 microsecond following
       ) as s
from temporal_time_timestamp_bound
order by tm, id;

select id, ts, sum(v) over (
         order by ts
         range between current row and interval 1 day following
       ) as s
from temporal_time_timestamp_bound
order by ts, id;

-- A magnitude that passes raw interval validation must not wrap while MINUTE
-- is converted to microseconds. The first frame reaches the partition end.
create table temporal_interval_conversion_bound(id int primary key, dt datetime(6), v int);
insert into temporal_interval_conversion_bound values
  (1, '2024-01-01 00:00:00.000000', 1),
  (2, '2024-01-01 00:00:11.000000', 10);
select id, sum(v) over (
         order by dt
         range between current row and interval 307445734562 minute following
       ) as s
from temporal_interval_conversion_bound
order by id;

-- #36433: DATE keys are midnight instants for sub-day RANGE bounds.
create table range_dates(id int primary key, d date);
insert into range_dates values (1, '2025-01-01'), (2, '2025-01-02'), (3, '2025-01-03');
select id,
  count(*) over (order by d range interval 1 hour preceding) as by_date,
  count(*) over (order by cast(d as datetime) range interval 1 hour preceding) as by_midnight
from range_dates order by id;
select id,
  count(*) over (order by d range between interval 1 hour following and unbounded following) as by_date,
  count(*) over (order by cast(d as datetime) range between interval 1 hour following and unbounded following) as by_midnight
from range_dates order by id;
select d - interval 1 hour as before_midnight, d + interval 1 hour as after_midnight
from range_dates where id = 2;

-- #36434: TIME frames include the exact 24-hour endpoint in both directions.
create table range_times(id int primary key, tm time(6));
insert into range_times values (1, '00:00:00'), (2, '00:00:01'), (3, '00:00:02'), (4, '24:00:00');
select id,
  count(*) over (order by tm range interval 1 day preceding) as by_day,
  count(*) over (order by tm range interval 24 hour preceding) as by_hour
from range_times order by id;
select id,
  count(*) over (order by tm range between current row and interval 1 day following) as by_day,
  count(*) over (order by tm range between current row and interval 24 hour following) as by_hour
from range_times order by id;
-- Scalar TIME subtraction still rejects DAY.
select tm - interval 1 day from range_times where id = 1;

-- A DAY must not collapse to a single microsecond.
update range_times set tm = '00:00:00.000001' where id = 2;
update range_times set tm = '00:00:00.000002' where id = 3;
select id,
  count(*) over (order by tm range interval 1 day preceding) as by_day,
  count(*) over (order by tm range interval 1 microsecond preceding) as by_us
from range_times where id <= 3 order by id;

drop table range_dates;
drop table range_times;
drop table t;
drop table temporal_time_timestamp_bound;
drop table temporal_interval_conversion_bound;
drop database window_temporal_range_bound;
