-- A name in a subquery of an ANY SHORTEST start condition finds what it finds
-- in the same pattern without ANY SHORTEST: not the columns of the scans the
-- search generates, nor those scans under the names e or w (#35430).
create database pgq_start_names;
use pgq_start_names;
create table pgq_employee (id bigint primary key, name varchar(32), manager_id bigint);
create table pgq_reports (id bigint primary key, src bigint, dst bigint);
create table pgq_company (id bigint primary key, name varchar(32));
create table pgq_far (id int primary key, label varchar(8), wcol int);
create table pgq_toward (id bigint primary key, src bigint, dst bigint, tcol int);
insert into pgq_employee values (1,'ann',null),(2,'bob',1),(3,'cy',1),(4,'q',2);
insert into pgq_reports values (1,2,1),(2,3,1),(3,4,2);
insert into pgq_company values (1,'q'),(2,'acme'),(3,'bob'),(9,'z');
insert into pgq_far values (1,'x',1),(2,'y',2);
insert into pgq_toward values (1,1,1,1),(2,2,2,2);
create property graph split_graph vertex tables (pgq_employee as people key (id) label person properties (name)) edge tables (pgq_reports as reports key (id) source key (src) references people (id) destination key (dst) references people (id) label reports_to no properties);
create property graph toward vertex tables (pgq_employee as people key (id) label person properties (name), pgq_far as far key (id) label far properties (label)) edge tables (pgq_toward as toward key (id) source key (src) references people (id) destination key (dst) references far (id) label goes no properties);
-- a column of the start that is no property, a property without a variable
select * from graph_table(split_graph match any shortest (a where exists (select 1 from pgq_reports r where manager_id = 1))-[is reports_to]->+(b) columns (a.name as a)) g;
select * from graph_table(split_graph match (a where exists (select 1 from pgq_reports r where manager_id = 1))-[is reports_to]->(b) columns (a.name as a)) g;
select * from graph_table(split_graph match any shortest (a where exists (select 1 from pgq_reports r where name = 'x'))-[is reports_to]->+(b) columns (a.name as a)) g;
select * from graph_table(split_graph match any shortest (a)-[is reports_to]->+(b) where exists (select 1 from pgq_reports r where manager_id = 1 and r.id = length(a.name)) columns (a.name as a)) g;
-- the first edge and the vertex it reaches
select * from graph_table(split_graph match any shortest (a where exists (select 1 from pgq_reports r where e.id = 1))-[is reports_to]->+(b) columns (a.name as a)) g;
select * from graph_table(split_graph match any shortest (a where exists (select 1 from pgq_employee r where src = 1))-[is reports_to]->+(b) columns (a.name as a)) g;
select * from graph_table(toward match any shortest (a is person where exists (select 1 from pgq_reports r where w.id = 1))-[is goes]->+(b) columns (a.name as a)) g;
select * from graph_table(toward match any shortest (a is person where exists (select 1 from pgq_reports r where wcol = 1))-[is goes]->+(b) columns (a.name as a)) g;
-- also in a view and a prepared statement
create view v_wrong as select * from graph_table(split_graph match any shortest (a where exists (select 1 from pgq_reports r where manager_id = 1))-[is reports_to]->+(b) columns (a.name as a)) g;
prepare s from 'select * from graph_table(split_graph match any shortest (a where exists (select 1 from pgq_reports r where manager_id = ?))-[is reports_to]->+(b) columns (a.name as a)) g';
-- a name of the enclosing query reads its column, as without ANY SHORTEST
select c.id from pgq_company c where exists (select 1 from graph_table(split_graph match any shortest (a where exists (select 1 from pgq_reports x where name = 'q' and x.src = 4))-[is reports_to]->+(b) columns (a.name as a)) g) order by c.id;
select c.id from pgq_company c where exists (select 1 from graph_table(split_graph match (a where exists (select 1 from pgq_reports x where name = 'q' and x.src = 4))-[is reports_to]->(b) columns (a.name as a)) g) order by c.id;
select c.id from pgq_company e, pgq_company c where c.id = e.id and exists (select 1 from graph_table(split_graph match any shortest (a where exists (select 1 from pgq_reports r where r.id = e.id))-[is reports_to]->+(b) columns (a.name as a)) g) order by c.id;
select o.w from (select 1 as e, 3 as w) o where exists (select 1 from graph_table(split_graph match any shortest (a where exists (select 1 from pgq_reports r where r.id = w))-[is reports_to]->+(b) columns (a.name as a)) g);
-- valid conditions keep their rows
select * from graph_table(split_graph match any shortest (a where exists (select 1 from pgq_reports r where id = length(a.name)))-[is reports_to]->+(b) columns (a.name as a, b.name as b)) g order by a, b;
select * from graph_table(toward match any shortest (a is person where exists (select 1 from pgq_far f where f.wcol = length(a.name) - 2))-[is goes]->+(b) columns (a.name as a, b.label as l)) g order by a, l;
select * from graph_table(split_graph match any shortest (a where exists (select 1 from pgq_reports `start edge` where `start edge`.id = length(a.name)))-[is reports_to]->+(b) columns (a.name as a, b.name as b)) g order by a, b;
prepare s from 'select * from graph_table(split_graph match any shortest (a where exists (select 1 from pgq_reports r where r.id = ?))-[is reports_to]->+(b) columns (a.name as a, b.name as b)) g order by a, b';
set @x = 1;
execute s using @x;
deallocate prepare s;
drop database pgq_start_names;
