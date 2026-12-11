-- @label:bvt

-- issue #33953: projection pruning removes the unused middle placeholder of a
-- prepared CTAS; the surviving placeholders must keep their original ordinals.
drop database if exists issue_33953_ctas_params;
create database issue_33953_ctas_params;
use issue_33953_ctas_params;

set @p1 = 11, @p2 = 22, @p3 = 33;

prepare p_mid from 'create table t_mid as select a, c from (select cast(? as int) as a, cast(? as int) as b, cast(? as int) as c) s';
execute p_mid using @p1, @p2, @p3;
select * from t_mid;

-- the prepared handle must be reusable and still bind the first and third arguments
drop table t_mid;
execute p_mid using @p1, @p2, @p3;
select * from t_mid;

drop table t_mid;
set @q1 = 44, @q2 = 55, @q3 = 66;
execute p_mid using @q1, @q2, @q3;
select * from t_mid;

-- control: the pruned placeholder is last, so the surviving ones are 1 and 2
prepare p_last from 'create table t_last as select a, b from (select cast(? as int) as a, cast(? as int) as b, cast(? as int) as c) s';
execute p_last using @p1, @p2, @p3;
select * from t_last;

-- control: a scalar subquery inside the pruned derived table keeps the witness path on
prepare p_sub from 'create table t_sub as select a, c from (select cast(? as int) as a, (select cast(? as int)) as b, cast(? as int) as c) s';
execute p_sub using @p1, @p2, @p3;
select * from t_sub;

-- control: a regexp consumer over a prepared string parameter in a pruned-middle CTAS
prepare p_re from 'create table t_re as select cast(regexp_like(a, ''^ab'') as signed) as hit, c from (select cast(? as char) as a, cast(? as int) as b, cast(? as int) as c) s';
set @s1 = 'abc', @s2 = 7, @s3 = 9;
execute p_re using @s1, @s2, @s3;
select * from t_re;

deallocate prepare p_mid;
deallocate prepare p_last;
deallocate prepare p_sub;
deallocate prepare p_re;
drop database issue_33953_ctas_params;
