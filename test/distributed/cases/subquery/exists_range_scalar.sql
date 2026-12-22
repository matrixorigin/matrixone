-- An EXISTS next to a scalar aggregate that is correlated through a range.
drop database if exists exists_range_scalar;
create database exists_range_scalar;
use exists_range_scalar;
create table o (id int primary key, k int);
insert into o values (1,1),(2,4),(3,4),(4,null),(5,0);
create table i (k int, v int);
insert into i values (1,5),(2,3),(2,3),(null,9);
insert into i select result+9, 1 from generate_series(1,40) g;
create table u (k int primary key);
insert into u values (1),(2);
insert into u select result+9 from generate_series(1,40) g;

select g.id, exists (select 1 from i where i.k = g.k) e, (select min(i.v) from i where i.k <= g.k) m from o g order by g.id;
select g.id, exists (select 1 from i where i.k = g.k) e, not exists (select 1 from i where i.k = g.k) n, (select min(i.v) from i where i.k <= g.k) m, (select count(*) from i where i.k <= g.k) c from o g order by g.id;
select g.id, exists (select 1 from u where u.k = g.k) e, (select min(i.v) from i where i.k <= g.k) m from o g order by g.id;
with g as (select id, k from o where id > 1) select g.id, exists (select 1 from i where i.k = g.k) e, (select min(i.v) from i where i.k <= g.k) m from g order by g.id;
select g.id from o g where (g.id = 3 or exists (select 1 from i where i.k = g.k)) and (select min(i.v) from i where i.k <= g.k) > 1 order by g.id;
select e, count(*) n from (select exists (select 1 from i where i.k = g.k) e, (select min(i.v) from i where i.k <= g.k) m from o g) x where m > 1 group by e order by e;
drop database exists_range_scalar;
