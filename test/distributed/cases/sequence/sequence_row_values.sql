drop database if exists seq_rows_33481;
create database seq_rows_33481;
use seq_rows_33481;
create table src(k int primary key);
insert into src values (1),(2),(3);
create sequence s start 1;

-- The reader sees this row's allocation, including on prepared statement reuse.
prepare p from 'select k, nextval(''s'') as n, currval(''s'') as c, lastval() as l from src order by k';
execute p;
execute p;
deallocate prepare p;
select currval('s') as c, lastval() as l;

create table dst(k int primary key, n bigint, c bigint, l bigint);
insert into dst select k, cast(nextval('s') as unsigned), cast(currval('s') as unsigned), cast(lastval() as unsigned) from src;
select * from dst order by k;

-- Removing DISTINCT must not prune the three sequence calls behind x.
create sequence distinct_seq start 1;
select min(n) as m from (select distinct n, x from (select n, cast(nextval('distinct_seq') as signed) as x from dst) a) q;
select nextval('distinct_seq') as v;

-- Multiple writes, dynamic names, skipped writes and a read before a write.
create sequence other_seq start 31;
select k, nextval('s') as a, nextval('other_seq') as b, currval('s') as c, lastval() as l from src order by k;
select k, nextval(if(k=2,'other_seq','s')) as n, currval('s') as c, currval('other_seq') as d, lastval() as l from src order by k;
select k, if(k=2,null,nextval('s')) as n, currval('s') as c, lastval() as l from src order by k;
select k, currval('s') as c, nextval('s') as n, lastval() as l from src order by k;
select k, concat(nextval('s'),'-',currval('s'),'-',lastval()) as vals from src order by k;
select k, setval('s',cast(k+50 as varchar)) as n, currval('s') as c, lastval() as l from src order by k;
select currval('s') as c, lastval() as l;

-- Each NOW call rounds to its own precision. Its output scale must
-- accommodate every row, including on prepared statement reuse.
create sequence precision_seq start 1;
prepare precision_stmt from 'select length(cast(t as char)) as width, cast(t as char)=rpad(expected,length(cast(t as char)),''0'') as same_value from (select now(cast(nextval(''precision_seq'') as signed)) as t, cast(now(cast(currval(''precision_seq'') as signed)) as char) as expected from src limit 3) q';
execute precision_stmt;
execute precision_stmt;
deallocate prepare precision_stmt;

-- TopN takes its result type from the first batch, but the winning row
-- comes from the next batch and needs all six fractional digits.
create sequence top_seq increment by 5 start with 1;
select k, n, prec, length(cast(t as char)) as width, cast(t as char)=expected as same_value,
       length(cast(d as char)) as cast_width from (
    select result as k, if(result in (1,8192),nextval('top_seq'),null) as n,
           lastval() as prec,
           date_add(now(cast(if(result=8192,'1',lastval()) as signed)), interval 1 second) as t,
           cast(date_add(now(6), interval 1 second) as char) as expected,
           cast(now(cast(lastval() as signed)) as datetime(2)) as d
    from generate_series(1,8193) g order by k desc limit 1
) q;

-- Joined rows consume one value each, including duplicate matches but not unmatched inputs.
create sequence join_seq start 1;
select count(*) as n from src l join dst r on l.k=r.k where cast(nextval('join_seq') as signed)<=3;
select nextval('join_seq') as v;
truncate table dst;
insert into dst(k,n) values (1,1),(2,1),(3,2),(4,2),(5,4);
select count(*) as n from src l join dst r on l.k=r.n and nextval('join_seq') is not null;
select nextval('join_seq') as v;

-- The first comparison is false. The second must allocate its own value.
create sequence or_seq start 1;
select count(*) as n from src l join dst r on l.k=r.k and l.k=1 where (cast(nextval('or_seq') as signed)=2 or cast(nextval('or_seq') as signed)=2);
select nextval('or_seq') as v;
select count(*) as n from src l join dst r on l.k=r.k and l.k=1 and (cast(nextval('or_seq') as signed)=5 or cast(nextval('or_seq') as signed)=5);
select nextval('or_seq') as v;

-- Four matching pairs. Extract the common key but retain both calls per pair.
select count(*) as n from src l join dst r on (l.k=r.n and cast(nextval('or_seq') as signed)<0) or (l.k=r.n and cast(nextval('or_seq') as signed)<0);
select nextval('or_seq') as v;

-- Only the first pair matches the second equality. It cannot be a hash key.
create sequence pair_seq start 1;
select count(r.k) as n from src l left join dst r on l.k=r.n and l.k+cast(nextval('pair_seq') as signed)=r.n+1;
select nextval('pair_seq') as v;

-- No right column is needed, but the ON and right scan still advance the sequence.
create sequence elim_seq start 1;
select count(*) as n from src l left join src r on (l.k=r.k and cast(nextval('elim_seq') as signed)<0) or (l.k=r.k and cast(nextval('elim_seq') as signed)<0);
select nextval('elim_seq') as v;
select count(*) as n from src l left join (select k from src where cast(nextval('elim_seq') as signed)<0) r on l.k=r.k;
select nextval('elim_seq') as v;

-- An INT column must not narrow an unbounded BIGINT operand.
create sequence wide_seq as bigint start 2147483648;
select count(r.k) as kept from src l left join src r on l.k=r.k and cast(nextval('wide_seq') as signed)>r.k;

-- Cross input batch boundaries and verify all persisted values.
create sequence large_seq start 1;
truncate table dst;
insert into dst select result, nextval('large_seq'), currval('large_seq'), lastval() from generate_series(1,16385) g;
select count(*), count(distinct n), min(n), max(n), sum(if(n=c,0,1)), sum(if(n=l,0,1)) from dst;
select currval('large_seq') as c, lastval() as l;

-- 16,385 candidate pairs cross lookup and output boundaries. Key 3 is unmatched.
create sequence hit_seq start 1;
select count(*) as n, count(r.k) as kept from src l left join dst r on l.k=if(r.k<16385,1,2) and cast(nextval('hit_seq') as signed)%2=1;
select nextval('hit_seq') as v;

-- The right input has three rows, but key 1 participates in 16,384 pairs.
select count(*) as n, count(r.k) as kept from dst l left join src r on if(l.k<16385,1,4)=r.k and cast(nextval('hit_seq') as signed)%2=r.k;
select nextval('hit_seq') as v;

-- Repeated strings span the scratch budget. NULL names must consume no values.
create table pair_input(k int primary key, s varchar(32), v varchar(2048));
insert into pair_input values (1,'hit_seq',repeat('x',2048)),(2,null,'x'),(3,'wide_seq','x');
select count(r.k) as kept from dst l left join pair_input r on if(l.k<=8192,1,if(l.k<16385,2,3))=r.k and nextval(r.s)<>r.v;
select nextval('hit_seq') as v;
select nextval('wide_seq') as v;

-- The filter sees the final allocation, not the last value of each input batch.
select count(*) as matches_found from (select distinct k,nextval('large_seq') as x from dst) d where x = currval('large_seq');
select nextval('large_seq') as v;

-- A projected alias must not let the observer move below DISTINCT.
select count(*) as matches_found from (select distinct k,x from (select k,nextval('large_seq') as x from dst) a) d where x = currval('large_seq');

-- A primary key proves uniqueness, but the other grouping key still runs (#34740).
create sequence pk_seq start 1;
select min(k) as m from (select distinct k, x from (select k, cast(nextval('pk_seq') as signed) as x from src) a) q;
select nextval('pk_seq') as v;

-- Filter and insert must use the same two values, 5 and 6.
truncate table dst;
insert into dst(k,n) select k,x from (select distinct k,cast(nextval('pk_seq') as signed) as x from src) d where x <= 6;
select n from dst order by n;
select nextval('pk_seq') as v;
drop database seq_rows_33481;
