-- #34790: LEFT JOIN TopN must preserve later matching ON evaluations.
drop database if exists issue34790;
create database issue34790;
use issue34790;
create table l_abs(k int, minv bigint);
create table r(k int);
insert into l_abs values (1,0),(2,-9223372036854775808);
insert into r values (1),(2),(3);
-- k=2 is a later matching row; ABS(MinInt64) must still report error 1690.
select l.k from l_abs l left join r on l.k=r.k and abs(l.minv)>0 order by l.k limit 1;
create table l_seq(k int);
insert into l_seq values (1),(2),(3);
create sequence s as bigint start with 1;
-- LIMIT 1 OFFSET 1 returns row 2 only after all three matching rows advance s.
select l.k from l_seq l left join r on l.k=r.k and nextval('s')>0 order by l.k limit 1 offset 1;
select last_seq_num, is_called from s;
drop database issue34790;
-- Teardown must remove the database and its sequence before a repeated run.
select count(*) as residue from mo_catalog.mo_database where datname = 'issue34790';
