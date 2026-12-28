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
create table edge(ts datetime, u bigint unsigned, i bigint, d double, n decimal(38,2));
insert into edge values
  ('2026-01-01 00:00:00', 18446744073709551610, -9223372036854775808, 1.4e308, -999999999999999999999999999999999999.97),
  ('2026-01-01 00:03:00', 18446744073709551614, -9223372036854775807, 1.6e308, -999999999999999999999999999999999999.98);
select count(*) from (
  select max(u) as u_mid, min(i) as i_mid, max(d) as d_mid, max(n) as n_mid from edge
  interval(ts, 1, minute) gapfill(partition) fill(linear)
) w where u_mid = 18446744073709551612 and i_mid = -9223372036854775808
  and d_mid = 1.5e308 and n_mid = -999999999999999999999999999999999999.98;
set time_zone = @tw_saved_zone;
drop database time_window_types;
