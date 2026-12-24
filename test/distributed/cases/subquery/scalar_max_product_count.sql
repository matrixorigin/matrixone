drop database if exists scalar_max_product_count;
create database scalar_max_product_count;
use scalar_max_product_count;

create table l (k bigint);
create table r (k bigint);
insert into l values (1), (1), (2);
insert into r values (1), (2), (null);

select count(*) as c from l cross join (select max(k) as ignored from r where k > 0) s where l.k > 0;
select count(*) as c from l where k > 0;
select count(*) as c from l cross join (select max(k) as ignored from r where k > 0) s where l.k < 0;
select count(*) from l cross join (select max(k) as ignored from r group by k) s;

delete from r;
select count(*) from l cross join (select max(k) as ignored from r) s;
select count(s.ignored) from l cross join (select max(k) as ignored from r) s;
select count(*) from l cross join (select max(k) as ignored from r having count(*) > 0) s;
select count(*) from l cross join (select max(k) as ignored from r limit 0) s;
insert into r values (null), (null);
select count(*) from l cross join (select max(k) as ignored from r) s;

create role scalar_max_product_count_left;
create user scalar_max_product_count_reader identified by '111' default role scalar_max_product_count_left;
grant connect on account * to scalar_max_product_count_left;
grant select on table scalar_max_product_count.l to scalar_max_product_count_left;
-- @session:id=1&user=sys:scalar_max_product_count_reader&password=111
select count(*) from scalar_max_product_count.l;
select count(*) from scalar_max_product_count.l cross join (
  select max(k) as ignored from scalar_max_product_count.r
) s;
-- @session
drop user scalar_max_product_count_reader;
drop role scalar_max_product_count_left;

insert into r values (1);
prepare count_filtered_left from 'select count(*) from l cross join (select max(k) as ignored from r where k > 0) s where l.k > ?';
prepare count_filtered_both from 'select count(*) from l cross join (select max(k) as ignored from r where k > ?) s where l.k > ?';
set @lower = 0, @upper = 1;
execute count_filtered_left using @lower;
execute count_filtered_both using @upper, @upper;
execute count_filtered_left using @upper;
execute count_filtered_both using @lower, @lower;
deallocate prepare count_filtered_left;
deallocate prepare count_filtered_both;

prepare count_previous_schema from 'select count(*) from l cross join (select max(k) as ignored from r) s';
execute count_previous_schema;
alter table r add column payload int;
alter table r drop column k;
execute count_previous_schema;
deallocate prepare count_previous_schema;

drop database scalar_max_product_count;
