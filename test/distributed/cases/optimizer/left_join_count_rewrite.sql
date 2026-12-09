drop database if exists left_join_count_rewrite;
create database left_join_count_rewrite;
use left_join_count_rewrite;
create table c(k int primary key);
create table f(id int primary key, k int not null, v int not null);
insert into c values (1),(2),(3),(4);
insert into f values (1,1,10),(2,1,11),(3,1,12),(4,3,13);
-- The admitted shape: an ungrouped COUNT of a source NOT NULL right column
-- over a pure LEFT equijoin. k=1 matches three duplicate rows, k=3 matches
-- one, and k=2 and k=4 stay unmatched, so only the four matches are counted.
select count(f.v) as n from c left join f on c.k=f.k;
-- The INNER oracle for the same multiplicity.
select count(f.v) as n from c join f on c.k=f.k;
-- Nullable-right fallback control: the same shape keeps ordinary COUNT and
-- skips the NULL match of k=1.
create table fn(id int primary key, k int, v int);
insert into fn values (1,1,10),(2,1,null),(3,1,12),(4,3,13);
select count(fn.v) as n from c left join fn on c.k=fn.k;
drop database left_join_count_rewrite;
-- Teardown postcondition, asserted in-case: a failed teardown must fail this
-- run itself, so the entry-time DROP IF EXISTS of a later run can never mask it.
select count(*) as residue from mo_catalog.mo_database where datname = 'left_join_count_rewrite';
