-- An ANY SHORTEST path whose pattern expands into several branches reads one
-- search in every branch (#35667). The rows are those of a search per branch.
create database pgq_shared_search;
use pgq_shared_search;
create table va (id bigint primary key, x int, s varchar(8));
create table vb (id bigint primary key, x int, t varchar(8));
create table eaa (id bigint primary key, w int, src bigint, dst bigint);
create table eab (id bigint primary key, w int, src bigint, dst bigint);
create table eba (id bigint primary key, w int, src bigint, dst bigint);
insert into va values (4,3,'c'),(3,null,'c'),(2,2,'a'),(7,0,'a'),(8,0,'c'),(1,3,'a');
insert into vb values (5,null,'a'),(3,1,null);
insert into eaa values (1,5,1,2),(2,1,3,1),(3,2,2,7),(4,1,1,4);
insert into eab values (1,0,1,3);
insert into eba values (1,4,3,8);
create property graph g vertex tables (va as va key (id) label A properties (id,x,s) label N properties (id,x), vb as vb key (id) label B properties (id,x,t) label N properties (id,x)) edge tables (eaa as eaa key (id) source key (src) references va (id) destination key (dst) references va (id) label R properties (id, w) label E properties (id, w), eab as eab key (id) source key (src) references va (id) destination key (dst) references vb (id) label S properties (id, w) label E properties (id, w), eba as eba key (id) source key (src) references vb (id) destination key (dst) references va (id) label Q properties (id, w) label E properties (id, w));
-- two end tables read the same search
select * from graph_table(g match any shortest (a is A)-[]->+(b) columns (a.id as a, b.id as b, b.x as bx)) t order by a, b;
select * from graph_table(g match any shortest (a is A)-[]->+(b) columns (a.id as a, b.id as b)) t order by a, b limit 3;
-- another pattern that expands into branches next to it
select count(*) from graph_table(g match (v0)-[]-(v1 is A)-[is R]-{1,1}(v2), any shortest (v3)-[]->*(v4) columns (v0.id a, v4.id b)) t;
select count(*) from graph_table(g match (v0)-[]-(v1 is A)-[is R]-{1,2}(v2), any shortest (v3)-[]->*(v4) columns (v0.id a, v4.id b)) t;
-- in EXISTS, correlated, and prepared
select id from va where exists (select 1 from graph_table(g match any shortest (a is A)-[]->+(b) columns (a.id as a, b.id as b)) t where t.a = va.id) order by id;
select id, (select count(*) from graph_table(g match any shortest (a is A)-[]->+(b) columns (a.id as a, b.id as b)) t where t.a = va.id) as n from va order by id;
prepare s from 'select * from graph_table(g match any shortest (a is A where a.id <= ?)-[]->+(b) columns (a.id as a, b.id as b)) t order by a, b';
set @k = 2;
execute s using @k;
set @k = 8;
execute s using @k;
deallocate prepare s;
-- an error in one branch fails the query
select count(*) from graph_table(g match any shortest (a is A)-[]->+(b) where b.id + 9223372036854775800 > 0 columns (a.id as a, b.id as b)) t;
drop database pgq_shared_search;
