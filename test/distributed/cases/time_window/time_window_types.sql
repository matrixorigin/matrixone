drop database if exists time_window_types;
create database time_window_types;
use time_window_types;
set @tw_saved_zone = @@time_zone;
set time_zone = '+08:00';
create table t(k int, ts datetime(6), n int, label varchar(16));
insert into t values
  (1, '2026-01-01 00:00:10', 10, 'alpha'),
  (1, '2026-01-01 00:02:10', 30, 'omega'),
  (1, null, 999, 'missing-time');

select min(ws), max(we) from
  (select _wstart as ws, _wend as we, count(*) from t interval(ts, 1, minute)) w;
select _wstart, count(*) from t where ts is null interval(ts, 1, minute);
select _wstart, max(label) from t interval(ts, 1, minute) gapfill(partition) fill(linear);
select k, _wstart, sum(n) from t group by k having max(label) is not null
  interval(ts, 1, minute) gapfill(partition) fill(linear);
select k, _wstart, sum(n) from t group by k having max(n) > 10
  interval(ts, 1, minute) gapfill(partition) fill(linear) order by _wstart;
set time_zone = @tw_saved_zone;
drop database time_window_types;
