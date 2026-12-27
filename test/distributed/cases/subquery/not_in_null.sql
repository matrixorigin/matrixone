-- Issue #35912: x NOT IN (subquery) must not keep a row whose comparison is
-- NULL on columns declared NOT NULL. The NULL comes from MAX() of an empty
-- set, an outer join, a FULL join or a scalar subquery, on either side.
-- Wanted values are MySQL 8.4's (checked by hand for the 1M-row sets).
drop database if exists not_in_null;
create database not_in_null;
use not_in_null;
create table nn_big (k int not null);
create table nn_small (k int not null);
create table s_small (k int not null);
create table s_big (k int not null);
insert into nn_big select result from generate_series(1, 1000000) g;
insert into nn_small select result from generate_series(500001, 501000) g;
insert into nn_small select result from generate_series(3000001, 3001000) g;
insert into s_small select result from generate_series(500501, 501500) g;
insert into s_big select result from generate_series(1, 1000000) g;
create view v_lj as select t.k as k from s_small s left join nn_small t on s.k = t.k;
create table a (id int not null);
create table b (id int not null, k int not null);
insert into a values (1),(2),(3);
insert into b values (1,1),(5,5);
-- @ignore:6,7,8
analyze table nn_big, nn_small, s_small, s_big;

-- The issue's statements.
select count(*) from a where a.id not in (select b.k from a x left join b on x.id = b.id);
select count(*) from a left join b on a.id = b.id where b.k not in (select id from a);
select count(*) from a where a.id not in (select max(k) from b where k < 0);
select count(*) from a where a.id <> all (select max(k) from b where k < 0);
select count(*) from a where not (a.id in (select max(k) from b where k < 0));
select count(*) from a where a.id not in (select b.k from a x right join b on x.id = b.id);
select count(*) from a where a.id not in (select max(b.k) from a x left join b on x.id = b.id group by x.id);
select a.id, a.id not in (select max(k) from b where k < 0) from a order by a.id;

-- NOT IN over outer joins, empty MAX(), FULL joins and scalar subqueries. A small
-- outer side whose key can be NULL, against a list that gets a runtime filter,
-- keeps main's answer (#35912 follow-up); those statements are left out.
select count(*) from nn_big o where o.k not in (select t.k from s_small s left join nn_small t on s.k = t.k);
select count(*) from nn_small o where o.k not in (select t.k from s_big s left join nn_small t on s.k = t.k);
select count(*) from nn_big o where o.k not in (select t.k from s_small s join nn_small t on s.k = t.k);
select count(*) from s_small s left join nn_small t on s.k = t.k where t.k not in (select k from nn_big where k < 0);
select count(*) from s_big s left join nn_small t on s.k = t.k where t.k not in (select k from nn_small where k > 2000000);
select count(*) from nn_big o where o.k not in (select k from v_lj);
select count(*) from nn_big o where o.k not in (select t.k from nn_small t full join s_small s on s.k = t.k);
select count(*) from nn_small o where o.k not in (select max(k) from nn_big where k < 0);
select count(*) from nn_small o where o.k not in (select max(k) + 5000000 from nn_big);
select count(*) from nn_small o where o.k not in (select (select k from nn_big where k = -1));
select count(*) from nn_big o where o.k not in (select max(k) from nn_small where k < 0);
select count(*) from nn_big o where o.k not in (select k from nn_small);
select count(*) from nn_small o where o.k not in (select k from nn_big);

-- The same with runtime filters forced. An outer key that can be NULL with a
-- filter on the list keeps main's answer (#35912 follow-up); those are left out.
set session optimizer_hints = 'runtimeFilter=1';
select count(*) from nn_big o where o.k not in (select t.k from s_small s left join nn_small t on s.k = t.k);
select count(*) from nn_small o where o.k not in (select t.k from s_big s left join nn_small t on s.k = t.k);
select count(*) from nn_big o where o.k not in (select t.k from s_small s join nn_small t on s.k = t.k);
select count(*) from s_small s left join nn_small t on s.k = t.k where t.k not in (select k from nn_big where k < 0);
select count(*) from s_big s left join nn_small t on s.k = t.k where t.k not in (select k from nn_small where k > 2000000);
select count(*) from nn_big o where o.k not in (select k from v_lj);
select count(*) from nn_big o where o.k not in (select t.k from nn_small t full join s_small s on s.k = t.k);
select count(*) from nn_small o where o.k not in (select max(k) from nn_big where k < 0);
select count(*) from nn_small o where o.k not in (select max(k) + 5000000 from nn_big);
select count(*) from nn_small o where o.k not in (select (select k from nn_big where k = -1));
select count(*) from nn_big o where o.k not in (select max(k) from nn_small where k < 0);
select count(*) from nn_big o where o.k not in (select k from nn_small);
select count(*) from nn_small o where o.k not in (select k from nn_big);
set session optimizer_hints = '';

-- NOT EXISTS reads its mark through IS TRUE: UNKNOWN stays "no match".
select count(*) from a left join b on a.id = b.id where not exists (select 1 from a i where i.id = b.k);
select count(*) from a where not exists (select 1 from (select b.k from a x left join b on x.id = b.id) l where l.k = a.id);
select count(*) from a where not exists (select 1 from (select max(k) mk from b where k < 0) l where l.mk = a.id);
select count(*) from a left join b on a.id = b.id where not ((b.k in (select id from a)) is true);
select count(*) from a left join b on a.id = b.id where (b.k in (select id from a)) is not true;

-- Shuffled joins on 1M rows, the list as the build and as the probe.
create table a1m (id int not null, primary key(id));
create table b1m (id int not null, k int not null, primary key(id));
create table c1m (id int not null, primary key(id));
insert into a1m select result from generate_series(1, 1000000) g;
insert into b1m select result, result from generate_series(1, 1000000) g;
insert into c1m select result + 2000000 from generate_series(1, 1000000) g;
create table m200k (id int not null, primary key(id));
create table mb200k (id int not null, k int not null, primary key(id));
create table s200k (id int not null, v varchar(20) not null);
create table sv1m (id int not null, v varchar(20) not null);
insert into m200k select result from generate_series(1, 200000) g;
insert into mb200k select result, result from generate_series(1, 200000) g;
insert into s200k select result, concat('k', result) from generate_series(1, 200000) g;
insert into sv1m select result, concat('k', result) from generate_series(1, 1000000) g;
-- @ignore:6,7,8
analyze table a1m, b1m, c1m, m200k, mb200k, s200k, sv1m;
select count(*) from a1m left join b1m on a1m.id = b1m.id where b1m.k not in (select id from c1m);
select count(*) from a1m left join b1m on a1m.id = b1m.id + 500000 where b1m.k not in (select id from c1m);
select count(*) from a1m left join b1m on a1m.id = b1m.id + 500000 where b1m.k not in (select id from c1m where id < 0);
select count(*) from a1m where a1m.id not in (select b1m.k from c1m left join b1m on c1m.id = b1m.id);
select count(*) from a1m where a1m.id not in (select b1m.k from a1m x left join b1m on x.id = b1m.id + 999999);
select count(*) from a1m where a1m.id not in (select b1m.k from a1m x left join b1m on x.id = b1m.id where x.id > 500000);
select count(*) from a1m left join b1m on a1m.id = b1m.id + 500000 where b1m.k not in (select id from a1m where id > 400000);
select count(*) from a1m left join b1m on a1m.id = b1m.id + 999999 where b1m.k not in (select id from c1m);
select count(*) from m200k left join mb200k on m200k.id = mb200k.id + 100000 where mb200k.k not in (select id from a1m where id < 0);
select count(*) from m200k left join mb200k on m200k.id = mb200k.id where mb200k.k not in (select b1m.k from a1m x left join b1m on x.id = b1m.id + 999999);
select count(*) from m200k left join mb200k on m200k.id = mb200k.id where mb200k.k not in (select b1m.k from a1m x left join b1m on x.id = b1m.id where x.id > 150000);
select count(*) from m200k left join mb200k on m200k.id = mb200k.id + 100000 where mb200k.k not in (select t.id from c1m t join a1m u on t.id = u.id + 2000000);
select count(*) from m200k left join mb200k on m200k.id = mb200k.id + 100000 where mb200k.k not in (select t.id from a1m t join b1m u on t.id = u.id where t.id > 50000);
select count(*) from s200k s left join sv1m t on s.id = t.id + 100000 where t.v not in (select v from sv1m where id > 50000);
select count(*) from sv1m o where o.v not in (select t.v from s200k s left join sv1m t on s.id = t.id + 199999);
select count(*) from m200k left join mb200k on m200k.id = mb200k.id + 100000 where mb200k.k not in (select u.id from b1m u join a1m t on u.id = t.id where u.id > 50000);
select count(*) from m200k left join mb200k on m200k.id = mb200k.id + 100000 where mb200k.k not in (select u.id from b1m u join a1m t on u.id = t.id where u.id > 2000000);
-- The list reuses the shuffle of the inner join below it.
select count(*) from m200k left join mb200k on m200k.id = mb200k.id + 100000 where mb200k.k not in (select u.id from b1m u join a1m t on u.id = t.id where u.id > 500000);

-- Grouping the NOT IN list can make RIGHT ANTI reuse its buckets.
-- With one missing partner the group for NULL rules out every outer row.
-- Matching that partner leaves the same disjoint keys without NULL.
select count(*) from m200k o where o.id not in (select t.k from a1m x left join b1m t on x.id = t.id and x.id <> 500000 where x.id >= 400000 group by t.k);
select count(*) from m200k o where o.id not in (select t.k from a1m x left join b1m t on x.id = t.id where x.id >= 400000 group by t.k);

-- A runtime filter or an index join on the list of a RIGHT ANTI join must not
-- drop its NULL key: a small, filtered outer side and a large list with one
-- NULL key (x.id = 1 has no partner), without and with a shuffle.
select count(*) from m200k where m200k.id > 199990 and m200k.id not in (select t.k from a1m x left join b1m t on x.id = t.id + 1);
select count(*) from mb200k where mb200k.k not in (select t.k from a1m x left join b1m t on x.id = t.id + 1);
select count(*) from m200k where m200k.id > 199990 and m200k.id not in (select t.k from a1m x left join b1m t on x.id = t.id + 1 where x.id between 2 and 99);

-- Outer keys that are NULL (behind a LEFT JOIN): dropped while the list has
-- rows, kept when it is empty. A list that gets a runtime filter from the
-- outer keys keeps main's answer for them (#35912 follow-up), so the cases
-- here have no such filter.
select count(*) from (select t.k as k from a1m x left join b1m t on x.id = t.id + 10 where x.id <= 20) o where o.k not in (select k from b1m where k < 0);
select count(*) from (select t.k as k from a1m x left join b1m t on x.id = t.id + 10) o where o.k not in (select k from b1m where k > 999990);

-- A LIMIT inside the list: only the rows it keeps count (2 and 1 here).
create table oo (k int not null);
create table bb (id int not null, k int not null);
insert into oo values (9);
insert into bb values (1,1),(2,2);
select k from oo where k not in (select bb.k from a left join bb on a.id = bb.id order by bb.k desc limit 2);
select k from oo where k not in (select bb.k from a left join bb on a.id = bb.id order by bb.k desc limit 3);
-- A NULL list key does not hide an error of the outer side.
create table e1k (id bigint not null);
insert into e1k select result from generate_series(1, 1000) g;
select count(*) from (select id from e1k where id * 9223372036854775807 > 0 limit 1000) o where id not in (select max(k) from b where k < 0);
-- ... nor an error of the join key itself.
create table ex1 (id bigint not null);
create table ey1 (k bigint not null);
insert into ex1 values (1),(2);
insert into ey1 values (1);
select count(*) from (select id * 9223372036854775807 as v from ex1) o where v not in (select max(k) from ey1 where k < 0);
select count(*) from (select id * 9223372036854775807 as v from ex1 limit 2) o where v not in (select max(k) from ey1 where k < 0);
-- A constant error in the list key is no NULL of the list: it fails the
-- statement when both sides have rows, and is not evaluated otherwise.
select count(*) from ex1 where id not in (select k + (9223372036854775807 * 2) from ey1);
select count(*) from ex1 where id not in (select k + (9223372036854775807 * 0) from ey1);
select count(*) from ex1 where id not in (select k + (9223372036854775807 * 2) from ey1 where k < 0);
select count(*) from ex1 where id < 0 and id not in (select k + (9223372036854775807 * 2) from ey1);
-- A domain the planner chose but the compiler did not bind (a TP query, a
-- prepared statement) leaves the join null-aware.
create table pa (id int not null);
create table pb (id int not null, k int not null);
create table pc (k int not null);
insert into pa select result from generate_series(1, 1000) g;
insert into pb select result, result from generate_series(1, 500) g;
insert into pc select 2000 + result from generate_series(1, 4000) g;
-- @ignore:6,7,8
analyze table pa, pb, pc;
select count(*) from pa left join pb on pa.id = pb.id where pb.k not in (select k from pc);
prepare pst from 'select count(*) from pa left join pb on pa.id = pb.id where pb.k not in (select k from pc)';
execute pst;
execute pst;
deallocate prepare pst;
-- In a recursive CTE the join keeps main's handling (its reader is not known
-- to read everything); a list without NULL gives the same rows.
with recursive r(i) as (select id from a where id = 1 union all select i + 1 from r where i < 3 and i not in (select max(k) from b where k = 1)) select * from r order by i;
-- A join-build domain considered but not chosen leaves the join null-aware.
create table d1k (id int not null);
create table dj (id int not null);
create table db5 (id int not null, k int not null);
create table dc (k int not null);
insert into d1k select result from generate_series(1, 1000) g;
insert into dj select result from generate_series(401, 900) g;
insert into db5 select result, result from generate_series(1, 500) g;
insert into dc select 2000 + result % 2 from generate_series(1, 4000) g;
-- @ignore:6,7,8
analyze table d1k, dj, db5, dc;
select count(*) from d1k join dj on d1k.id = dj.id left join db5 on d1k.id = db5.id where db5.k not in (select k from dc);

-- Two IN, ANY or ALL subqueries in one statement keep main's joins: the NULL
-- a corrected inner NOT IN returns must not meet an outer join that still
-- keeps NULL keys (all of these are right on main too).
create table cx (id bigint not null);
create table cy (k bigint not null);
create table cz (id bigint not null);
create table cbig (id bigint not null primary key);
insert into cx values (1);
insert into cy values (2);
insert into cz values (1);
insert into cbig select result from generate_series(1, 1000) g;
-- @ignore:6,7,8
analyze table cx, cy, cz, cbig;
select id from cx where id not in (select max(id) from cx where id not in (select max(k) from cy where k < 0)) limit 1;
select count(*) from (select max(id) as v from cx where id not in (select max(k) from cy where k < 0)) o where v not in (select id from cbig);
select id from cz where id not in (select max(id) from cx where id not in (select max(k) from cy where k < 0)) for update;
set sql_select_limit = 1;
select id from cx where id not in (select max(id) from cx where id not in (select max(k) from cy where k < 0));
set sql_select_limit = default;
update cz set id = 99 where id not in (select max(id) from cx where id not in (select max(k) from cy where k < 0));
select * from cz;
delete from cz where id not in (select max(id) from cx where id not in (select max(k) from cy where k < 0));
select * from cz;
create view cv as select max(id) as m from cx where id not in (select max(k) from cy where k < 0);
select id from cx where id not in (select m from cv) limit 1;
with c as (select max(id) as m from cx where id not in (select max(k) from cy where k < 0)) select id from cx where id not in (select m from c) and id not in (select m from c) limit 1;
drop view cv;

-- #35912. A simple scan must filter UNKNOWN before taking a prefix.
-- MAX over zero rows emits one NULL, unlike a genuinely empty list.
-- Reuse each prepared statement across session limits and list contents.
create table px (id bigint not null);
create table py (k bigint not null);
insert into px values (1),(2);
insert into py values (1);
select id from px where id not in (select max(k) from py where k < 0) limit 1;
select id from px where id = 2 and id not in (select k from py where k < 0) limit 1;
select id from px where id not in (select max(k) from py) limit 1;
select id from px where id not in (select max(k) from py) limit 0;
prepare pnull from 'select id from px where id not in (select max(k) from py where k < 0)';
prepare pnonull from 'select id from px where id not in (select k from py)';
prepare pparam from 'select id from px where id > ? and id not in (select max(k) from py where k < ?)';
execute pnull;
set sql_select_limit = 1;
execute pnull;
execute pnonull;
set sql_select_limit = default;
execute pnull;
execute pnonull;
set @a = 0;
set @b = 0;
execute pparam using @a, @b;
set @b = 5;
execute pparam using @a, @b;
set sql_select_limit = 1;
set @b = 0;
execute pparam using @a, @b;
set @b = 5;
execute pparam using @a, @b;
set @b = 0;
execute pparam using @a, @b;
set sql_select_limit = default;
execute pparam using @a, @b;
-- A non-NULL list still returns the unmatched row under both settings.
prepare pdep from 'select id from px where id not in (select max(k) from py where k < 9)';
execute pdep;
set sql_select_limit = 1;
execute pdep;
set sql_select_limit = default;
execute pdep;
deallocate prepare pdep;
deallocate prepare pnull;
deallocate prepare pnonull;
deallocate prepare pparam;

-- Writes also consume their complete input through a LOCK_OP. Preserve the
-- null-aware NOT IN facts through that pass-through node.
create table dml_target (id int not null primary key, n int not null);
create table dml_src (id int not null);
create table dml_list (k int not null);
insert into dml_target values (1,0),(2,0);
insert into dml_src values (1),(2);
insert into dml_list values (1);
start transaction;
select id from dml_target where id not in (select max(k) from dml_list where k < 0) for update;
rollback;
select id from dml_target where id not in (select max(k) from dml_list where k < 0);
update dml_target set n = 7 where id not in (select max(k) from dml_list where k < 0);
select * from dml_target order by id;
delete from dml_target where id not in (select max(k) from dml_list where k < 0);
select * from dml_target order by id;
update dml_target set n = 9 where id not in (
    select dml_list.k from dml_src left join dml_list on dml_src.id = dml_list.k
    where dml_src.id = 2
);
select * from dml_target order by id;
delete from dml_target where id not in (
    select dml_list.k from dml_src left join dml_list on dml_src.id = dml_list.k
    where dml_src.id = 2
);
select * from dml_target order by id;

-- A spilling build gives the same answers.
set @saved_join_spill_mem = @@join_spill_mem;
set join_spill_mem = 1048576;
select count(*) from a1m where a1m.id not in (select t.k from a1m x left join b1m t on x.id = t.id and x.id <> 500000);
select count(*) from a1m left join b1m on a1m.id = b1m.id + 500000 where b1m.k not in (select id from c1m);
select count(*) from a1m where a1m.id not in (select b1m.k from c1m left join b1m on c1m.id = b1m.id);
select count(*) from a1m where a1m.id not in (select b1m.k from a1m x left join b1m on x.id = b1m.id where x.id > 500000);
select count(*) from m200k left join mb200k on m200k.id = mb200k.id where mb200k.k not in (select b1m.k from a1m x left join b1m on x.id = b1m.id + 999999);
select count(*) from m200k left join mb200k on m200k.id = mb200k.id where mb200k.k not in (select b1m.k from a1m x left join b1m on x.id = b1m.id where x.id > 150000);
set join_spill_mem = @saved_join_spill_mem;

drop database not_in_null;
