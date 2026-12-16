-- CREATE AGGREGATE aggregates as window functions, and moving aggregates
-- (MSFUNC, MINVFUNC, MSTYPE, MFINALFUNC, MINITCOND).
drop database if exists uda_window;
create database uda_window;
use uda_window;
create table t (g int, i int, k int, s varchar(10));
insert into t values (1, 1, 3, 'c'), (1, 2, null, 'a'), (1, 3, 2, 'b'), (1, 4, 5, 'z'), (1, 5, 4, 'd'),
  (2, 6, 7, 'e'), (2, 7, null, 'f'), (2, 8, -1, 'z'), (2, 9, 6, 'g'), (3, 10, 8, 'h');
create function app(st text, x varchar) returns text language sql as 'concat($1, $2)';
create function unapp(st text, x varchar) returns text language sql as 'if($2 = ''z'', null, substring($1, char_length($2) + 1))';
create function avg_step(s double, n bigint, x double) returns (s double, n bigint) language starlark as 'def main(s, n, x): return (s, n) if x == None else (s + x, n + 1)' handler 'main';
create function avg_unstep(s double, n bigint, x double) returns (s double, n bigint) language starlark as 'def main(s, n, x): return (s, n) if x == None else (s - x, n - 1)' handler 'main';
create function avg_final(s double, n bigint) returns double language starlark as 'def main(s, n): return None if n == 0 else s / n' handler 'main';
create aggregate my_sum (bigint) (sfunc = '+', stype = bigint, combinefunc = '+');
create aggregate my_sum1 (bigint) (sfunc = '+', stype = bigint);
create aggregate cat (varchar) (sfunc = concat, stype = text, initcond = '');
create aggregate msum (bigint) (sfunc = '+', stype = bigint, msfunc = '+', minvfunc = '-', mstype = bigint);
create aggregate mcat (varchar) (sfunc = app, stype = text, initcond = '', msfunc = app, minvfunc = unapp, mstype = text, minitcond = '');
create aggregate mavg (double) (sfunc = avg_step, stype = (double, bigint), finalfunc = avg_final, initcond = (0, 0),
  msfunc = avg_step, minvfunc = avg_unstep, mstype = (double, bigint), mfinalfunc = avg_final, minitcond = (0, 0));

-- an aggregate under OVER: the whole partition, a running frame with and
-- without COMBINEFUNC, and a frame of each row
select g, i, my_sum(k) over (partition by g) a, sum(k) over (partition by g) b, cat(s) over (partition by g) c from t order by i;
select g, i, my_sum(k) over w a, my_sum1(k) over w b, sum(k) over w c, cat(s) over w d
  from t window w as (partition by g order by i rows between unbounded preceding and current row) order by i;
select i, my_sum1(k) over (order by i rows between 1 preceding and 1 following) a,
  sum(k) over (order by i rows between 1 preceding and 1 following) b,
  cat(s) over (order by i rows between 1 preceding and 1 following) c from t order by i;

-- a moving aggregate slides a frame whose start moves: its rows enter with
-- MSFUNC and leave with MINVFUNC; a strict one skips NULLs, and a frame of
-- none is NULL
select g, i, msum(k) over w a, sum(k) over w b
  from t window w as (partition by g order by i rows between 2 preceding and current row) order by i;
select i, msum(k) over w a, sum(k) over w b
  from t window w as (order by i rows between 1 following and 2 following) order by i;
select k, msum(k) over w a, sum(k) over w b
  from t window w as (order by k range between 2 preceding and 1 following) order by k, i;
-- MINVFUNC returning NULL (taking a 'z' out) recomputes the frame
select i, mcat(s) over (order by i rows between 2 preceding and current row) a, cat(s) over (order by i rows between 2 preceding and current row) b from t order by i;
-- a state of two values and an MFINALFUNC
select i, mavg(k) over w a, avg(k) over w b from t window w as (order by i rows between 3 preceding and current row) order by i;
-- the moving definition serves only a sliding frame
select g, msum(k), mcat(s) from t group by g order by g;
select i, msum(k) over (order by i) a, mcat(s) over (partition by g) b from t order by i;

-- many rows agree with SUM and AVG (whose DECIMAL result has 4 places)
drop table if exists big;
create table big (i int, v bigint);
insert into big select result, if(result % 7 = 0, null, result % 101 - 50) from generate_series(1, 20000) g;
select count(*) from (select msum(v) over w a, sum(v) over w b, mavg(v) over w c, avg(v) over w d
  from big window w as (order by i rows between 50 preceding and 10 preceding)) x
  where not (a <=> b) or abs(c - d) > 6e-5 or (c is null) <> (d is null);
select count(*) from (select msum(v) over w a, sum(v) over w b
  from big window w as (partition by i % 13 order by v range between 5 preceding and 5 following)) x
  where not (a <=> b);
-- a running frame and the whole partition, of many rows
select count(*) from (select my_sum(v) over (order by i) a, sum(v) over (order by i) b,
  my_sum1(v) over (order by i) c from big) x where not (a <=> b) or not (c <=> b);
select count(*), min(a) = max(a) from (select my_sum(v) over () a, sum(v) over () b from big) x where a <=> b;

-- a function that is not a window function takes no OVER
select abs(k) over () from t;
select grouping(g) over () from t group by g;

-- the moving options come together, of one strictness, with the result
create aggregate bad1 (bigint) (sfunc = '+', stype = bigint, msfunc = '+', mstype = bigint);
create aggregate bad2 (bigint) (sfunc = '+', stype = bigint, msfunc = '+', minvfunc = '-');
create aggregate bad3 (bigint) (sfunc = '+', stype = bigint, msfunc = '+', minvfunc = unapp, mstype = bigint);
create aggregate bad4 (varchar) (sfunc = app, stype = text, msfunc = concat, minvfunc = unapp, mstype = text, minitcond = '');
create aggregate bad5 (bigint) (sfunc = '+', stype = bigint, msfunc = '+', minvfunc = '-', mstype = double, minitcond = 0);
create aggregate bad6 (bigint) (sfunc = '+', stype = bigint, msfunc = '+', minvfunc = '-', mstype = bigint, minitcond = (0, 1));
create aggregate bad7 (bigint) (sfunc = '+', stype = bigint, msfunc = '+', msfunc = '-', minvfunc = '-', mstype = bigint);
create aggregate bad8 (bigint) (sfunc = '+', stype = bigint, msfunc = '+', minvfunc = '-', mstype = bigint, minitcond = 'abc');
-- a function of a moving definition cannot be dropped, nor change its result
drop function unapp(text, varchar);
create or replace function avg_unstep(s double, n bigint, x double) returns double language starlark as 'def main(s, n, x): return s' handler 'main';
drop aggregate mcat(varchar);
drop function unapp(text, varchar);

drop database uda_window;
