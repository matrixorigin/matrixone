drop database if exists udtf_cb;
drop database if exists udtf_cb_clone;
create database udtf_cb;
use udtf_cb;

-- NEXTFUNC alone: the arguments are the state
create function series_next(cur bigint, hi bigint) returns (more bool, n bigint, cur bigint, hi bigint) language sql as 'select $1 <= $2, $1, $1 + 1, $2';
create function my_series(lo bigint, hi bigint) returns table (n bigint) (nextfunc = series_next);
create function st_next(cur bigint, hi bigint) returns (bool, bigint, bigint, bigint) language starlark as 'def f(c, h): return (c <= h, c, c + 1, h)' handler 'f';
create function st_series(lo bigint, hi bigint) returns table (n bigint) (nextfunc = st_next);
select * from my_series(1, 3) s order by n;
select n from my_series(1, 5) as s where n % 2 = 1 order by n;
select my_series.n from my_series(2, 3) order by 1;
select * from my_series(3, 1) s;
select * from my_series(1, null) s;
-- more than one batch of rows
select count(*), sum(n), min(n), max(n) from my_series(1, 20000) s;

-- LIMIT stops the NEXTFUNC calls of a call with constant arguments
select * from my_series(1, 4611686018427387904) s limit 3;
select * from my_series(1, 4611686018427387904) s limit 2 offset 3;
select * from my_series(1, 100) s where n > 50 limit 2;
select count(*) from (select * from my_series(1, 100000) s limit 9000) x;
explain select * from my_series(1, 4611686018427387904) s limit 3;
prepare pl from 'select * from my_series(1, 4611686018427387904) s limit ?';
set @l = 2;
execute pl using @l;
set @l = 4;
execute pl using @l;
deallocate prepare pl;

-- arguments that read another FROM item run once per row (APPLY)
create table t(id int, k int);
insert into t values (1, 2), (2, 0), (3, 3), (4, null);
select t.id, s.n from t, my_series(1, t.k) s order by 1, 2;
select t.id, s.n from t left join my_series(1, t.k) s on true order by 1, 2;
select t.id, s.n from t cross apply my_series(1, t.k) s order by 1, 2;
select t.id, s.n from t outer apply my_series(1, t.k) s order by 1, 2;
select count(*) from t cross apply my_series(1, 100) s;
select count(*) from (select s.n from t cross apply my_series(1, t.k) s limit 4) x;
-- the invocations of a left batch run together; ON sees each row's own left values
select t.id, s.n from t left join my_series(1, t.k) s on s.n > 1 order by 1, 2;
select t.id, s.n from t left join my_series(1, t.k) s on s.n < t.id order by 1, 2;
create table big(id int, k int);
insert into big select result, result % 5 from generate_series(1, 12000) g;
select count(*), sum(s.n), count(distinct big.id) from big cross apply my_series(1, big.k) s;
select count(*), sum(s.n is null) from big outer apply my_series(1, big.k) s;
select count(*), sum(s.n) from big cross apply st_series(1, big.k) s;

-- INITFUNC, a state of two columns, and a Starlark NEXTFUNC
create function w_init(s varchar(100)) returns (varchar(100), int) language sql as 'select $1, 0';
create function w_next(rest varchar(100), pos int) returns (bool, varchar(100), int, varchar(100), int) language starlark as 'def f(rest, pos):\n  s = (rest or "").lstrip()\n  if s == "": return (False, None, None, None, None)\n  i = s.find(" ")\n  if i < 0: return (True, s, pos + 1, "", pos + 1)\n  return (True, s[:i], pos + 1, s[i:], pos + 1)' handler 'f';
create function words(s varchar(100)) returns table (word varchar(100), pos int) (stype = (varchar(100), int), initfunc = w_init, nextfunc = w_next);
select * from words('the quick  brown fox') w order by pos;
select pos from words('a b c') w order by pos;
select count(*) from words('a b c') w;
create table docs(id int, body varchar(100));
insert into docs values (1, 'hello world'), (2, ''), (3, null), (4, 'one');
select d.id, w.word, w.pos from docs d cross apply words(d.body) w order by 1, 3;

-- a builtin INITFUNC; a strict INITFUNC yields no rows for a NULL argument
create function cd_next(x bigint) returns (bool, bigint, bigint) language sql as 'select $1 > 0, $1, $1 - 1';
create function countdown(x bigint) returns table (n bigint) (stype = bigint, initfunc = 'abs', nextfunc = cd_next);
select * from countdown(-3) c order by n desc;
select * from countdown(null) c;
-- a jq NEXTFUNC
create function jq_next(x bigint) returns (bool, bigint, bigint) language jq as '[(.[0] > 0), .[0], (.[0] - 1)]';
create function jq_countdown(x bigint) returns table (n bigint) (nextfunc = jq_next);
select * from jq_countdown(3) c order by n;

-- views, prepared statements and REPLACE
create view v1 as select n from countdown(2) c;
select * from v1 order by n;
prepare p1 from 'select * from countdown(?) c order by n';
set @a = 2;
execute p1 using @a;
create function cd10_next(x bigint) returns (bool, bigint, bigint) language sql as 'select $1 > 0, $1 * 10, $1 - 1';
create or replace function countdown(x bigint) returns table (n bigint) (stype = bigint, nextfunc = cd10_next);
execute p1 using @a;
select * from v1 order by n;
deallocate prepare p1;
explain select * from my_series(1, 2) s;

-- a function the table function calls cannot be dropped, or replaced with other return types
drop function series_next(bigint, bigint);
create or replace function series_next(cur bigint, hi bigint) returns (more bool, n int, cur bigint, hi bigint) language sql as 'select $1 <= $2, $1, $1 + 1, $2';
create or replace function series_next(cur bigint, hi bigint) returns (more bool, n bigint, cur bigint, hi bigint) language sql as 'select $1 < $2, $1, $1 + 1, $2';
select * from my_series(1, 3) s order by n;

-- declarations the callbacks do not match
create function bad1(x int) returns table (y int) (nextfunc = series_next);
create function bad2(lo bigint, hi bigint) returns table (n int) (nextfunc = series_next);
create function bad3(lo bigint, hi bigint) returns table (n bigint) (stype = (bigint, int), nextfunc = series_next);
create function bad4(lo bigint, hi bigint) returns table (n bigint) (nextfunc = my_series);
create function nb(x bigint) returns (bigint, bigint, bigint) language sql as 'select 1, 2, 3';
create function bad5(x bigint) returns table (n bigint) (nextfunc = nb);
create function bad6(x bigint) returns table (n bigint) (stype = (bigint, bigint), initfunc = 'abs', nextfunc = series_next);
create function bad7(x bigint) returns table (n bigint) (initfunc = 'abs');
create function bad8(x bigint) returns table (n bigint) (nextfunc = cd_next, nextfunc = cd_next);
-- the kinds of call
select series_next(1, 2);
select * from series_next(1, 2) s;
select my_series(1, 2);

-- a clone calls the clone's functions
create database udtf_cb_clone clone udtf_cb;
create or replace function udtf_cb.series_next(cur bigint, hi bigint) returns (more bool, n bigint, cur bigint, hi bigint) language sql as 'select $1 <= $2, $1 * 100, $1 + 1, $2';
select * from udtf_cb_clone.my_series(1, 2) s order by n;
select * from udtf_cb.my_series(1, 2) s order by n;

drop function my_series(bigint, bigint);
drop function series_next(bigint, bigint);
drop database udtf_cb_clone;
drop database udtf_cb;
