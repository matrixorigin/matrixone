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

-- NOT IN over outer joins, empty MAX(), FULL joins and scalar subqueries.
select count(*) from nn_big o where o.k not in (select t.k from s_small s left join nn_small t on s.k = t.k);
select count(*) from nn_small o where o.k not in (select t.k from s_big s left join nn_small t on s.k = t.k);
select count(*) from nn_big o where o.k not in (select t.k from s_small s join nn_small t on s.k = t.k);
select count(*) from s_small s left join nn_small t on s.k = t.k where t.k not in (select k from nn_big);
select count(*) from s_small s left join nn_small t on s.k = t.k where t.k not in (select k from nn_big where k < 500700);
select count(*) from s_small s left join nn_small t on s.k = t.k where t.k not in (select k from nn_big where k < 0);
select count(*) from s_big s left join nn_small t on s.k = t.k where t.k not in (select k from nn_small where k > 2000000);
select count(*) from (select t.k as k from s_small s left join nn_small t on s.k = t.k) d where d.k not in (select k from nn_big where k < 500700);
select count(*) from v_lj d where d.k not in (select k from nn_big where k < 500700);
select count(*) from nn_big o where o.k not in (select k from v_lj);
select count(*) from nn_small t right join s_small s on s.k = t.k where t.k not in (select k from nn_big where k < 500700);
select count(*) from nn_small t full join s_small s on s.k = t.k where t.k not in (select k from nn_big where k < 500700);
select count(*) from nn_big o where o.k not in (select t.k from nn_small t full join s_small s on s.k = t.k);
select count(*) from nn_small o where o.k not in (select max(k) from nn_big where k < 0);
select count(*) from nn_small o where o.k not in (select max(k) + 5000000 from nn_big);
select count(*) from nn_small o where o.k not in (select (select k from nn_big where k = -1));
select count(*) from nn_big o where o.k not in (select max(k) from nn_small where k < 0);
select count(*) from nn_big o where o.k not in (select k from nn_small);
select count(*) from nn_small o where o.k not in (select k from nn_big);

-- The same with runtime filters forced.
set session optimizer_hints = 'runtimeFilter=1';
select count(*) from nn_big o where o.k not in (select t.k from s_small s left join nn_small t on s.k = t.k);
select count(*) from nn_small o where o.k not in (select t.k from s_big s left join nn_small t on s.k = t.k);
select count(*) from nn_big o where o.k not in (select t.k from s_small s join nn_small t on s.k = t.k);
select count(*) from s_small s left join nn_small t on s.k = t.k where t.k not in (select k from nn_big);
select count(*) from s_small s left join nn_small t on s.k = t.k where t.k not in (select k from nn_big where k < 500700);
select count(*) from s_small s left join nn_small t on s.k = t.k where t.k not in (select k from nn_big where k < 0);
select count(*) from s_big s left join nn_small t on s.k = t.k where t.k not in (select k from nn_small where k > 2000000);
select count(*) from (select t.k as k from s_small s left join nn_small t on s.k = t.k) d where d.k not in (select k from nn_big where k < 500700);
select count(*) from v_lj d where d.k not in (select k from nn_big where k < 500700);
select count(*) from nn_big o where o.k not in (select k from v_lj);
select count(*) from nn_small t right join s_small s on s.k = t.k where t.k not in (select k from nn_big where k < 500700);
select count(*) from nn_small t full join s_small s on s.k = t.k where t.k not in (select k from nn_big where k < 500700);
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
select count(*) from m200k left join mb200k on m200k.id = mb200k.id + 100000 where mb200k.k not in (select id from a1m where id > 50000);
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

-- A runtime filter or an index join on the list of a RIGHT ANTI join must not
-- drop its NULL key: a small, filtered outer side and a large list with one
-- NULL key (x.id = 1 has no partner), without and with a shuffle.
select count(*) from m200k where m200k.id > 199990 and m200k.id not in (select t.k from a1m x left join b1m t on x.id = t.id + 1);
select count(*) from mb200k where mb200k.k not in (select t.k from a1m x left join b1m t on x.id = t.id + 1);
select count(*) from m200k where m200k.id > 199990 and m200k.id not in (select t.k from a1m x left join b1m t on x.id = t.id + 1 where x.id between 2 and 99);

-- Outer keys that are NULL (behind a LEFT JOIN): dropped while the list has
-- rows, kept when it is empty. The outer build must not let its runtime
-- filter empty the list's scan.
select count(*) from (select t.k as k from a1m x left join b1m t on x.id = t.id + 10 where x.id <= 20) o where o.k not in (select k from b1m where k > 100);
select count(*) from (select t.k as k from a1m x left join b1m t on x.id = t.id + 10 where x.id <= 20) o where o.k not in (select k from b1m where k < 0);
select count(*) from (select t.k as k from a1m x left join b1m t on x.id = t.id + 10) o where o.k not in (select k from b1m where k > 999990);

-- A spilling build gives the same answers.
set @saved_join_spill_mem = @@join_spill_mem;
set join_spill_mem = 1048576;
select count(*) from (select t.k as k from a1m x left join b1m t on x.id = t.id + 10 where x.id <= 20) o where o.k not in (select k from b1m where k > 100);
select count(*) from a1m where a1m.id not in (select t.k from a1m x left join b1m t on x.id = t.id and x.id <> 500000);
select count(*) from a1m left join b1m on a1m.id = b1m.id + 500000 where b1m.k not in (select id from c1m);
select count(*) from a1m where a1m.id not in (select b1m.k from c1m left join b1m on c1m.id = b1m.id);
select count(*) from a1m where a1m.id not in (select b1m.k from a1m x left join b1m on x.id = b1m.id where x.id > 500000);
select count(*) from m200k left join mb200k on m200k.id = mb200k.id where mb200k.k not in (select b1m.k from a1m x left join b1m on x.id = b1m.id + 999999);
select count(*) from m200k left join mb200k on m200k.id = mb200k.id where mb200k.k not in (select b1m.k from a1m x left join b1m on x.id = b1m.id where x.id > 150000);
set join_spill_mem = @saved_join_spill_mem;

drop database not_in_null;
