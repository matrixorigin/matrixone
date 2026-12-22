-- FOUND_ROWS() reads coordinator session state. A shuffled GROUP BY or join
-- that evaluates it must keep every owner on the coordinator (#35390).
-- Over 512 blocks (about 4.2M rows) are needed for a MULTICN plan.
drop database if exists found_rows_shuffle;
create database found_rows_shuffle;
use found_rows_shuffle;

create table t(k bigint primary key, v bigint);
insert into t select result, result % 7 from generate_series(1, 5000000, 1) g;
-- @regex("returnStr.*OK",true)
select mo_ctl('dn', 'flush', 'found_rows_shuffle.t');

select k from t order by k limit 3;
select count(*) as wrong_groups
from (select k, max(v + found_rows()) as m from t group by k) g
where m <> (k % 7) + 3;

select k from t order by k limit 3;
select count(*) as having_groups
from (select k, max(v) as m from t group by k having max(v) + found_rows() >= 4) g;

select k from t order by k limit 4;
select count(b.k) as join_rows
from t a left join t b on a.k = b.k and a.v + b.v + found_rows() >= 4;

drop database found_rows_shuffle;
