drop database if exists runtime_filter_through_aggregate;
create database runtime_filter_through_aggregate;
use runtime_filter_through_aggregate;
create table person(id bigint not null primary key, name varchar(20), code char(6));
create table mail(pid bigint not null, addr varchar(60) not null, primary key(pid, addr));
create table work(pid bigint not null, org int not null, year int, primary key(pid, org));
create table org(oid int not null primary key, oname varchar(20));
create table tag(code char(6), v int);
insert into person select result, concat('n', result % 97), concat('c', result % 50) from generate_series(1, 5000) g;
insert into mail select p.id, concat('m', g.result, '@', p.id) from person p, generate_series(1, 8) g where p.id % 5 <> 0;
insert into work select p.id, g.result, 2000 + (p.id + g.result) % 20 from person p, generate_series(1, 4) g where p.id % 3 = 0;
insert into org select result, concat('o', result) from generate_series(1, 4) g;
insert into tag select concat('c', result % 50), result from generate_series(1, 500) g;
-- @regex("returnStr.*OK",true)
select mo_ctl('dn', 'flush', 'runtime_filter_through_aggregate.person');
-- @regex("returnStr.*OK",true)
select mo_ctl('dn', 'flush', 'runtime_filter_through_aggregate.mail');
-- @regex("returnStr.*OK",true)
select mo_ctl('dn', 'flush', 'runtime_filter_through_aggregate.work');
-- @ignore:7,8,10
analyze table person(id, name);
-- @ignore:7,8,10
analyze table mail(pid, addr);
-- @ignore:7,8,10
analyze table work(pid, org);
-- the list side scans only the people that the LIMIT keeps
-- @regex("Runtime Filter Probe: mail.pid", true)
explain select id, (select group_concat(addr order by addr) from mail where pid = person.id) as mails from person order by name, id limit 4;
select id, (select group_concat(addr order by addr) from mail where pid = person.id) as mails from person order by name, id limit 4;
select id, (select count(*) from mail where pid = person.id) as n, (select max(addr) from mail where pid = person.id) as m from person order by id limit 6;
-- two lists, one over a join; people without rows keep NULL
select id, (select group_concat(addr order by addr) from mail where pid = person.id) as mails,
  (select group_concat(concat(oname, ' ', year) order by oname) from work, org where pid = person.id and org = oid) as jobs
from person order by id limit 5;
-- the second list concatenates text and integers over a join, and gets the filter too
-- @regex("Runtime Filter Probe: work.pid", true)
explain select id, (select group_concat(concat(oname, ' ', year) order by oname) from work, org where pid = person.id and org = oid) as jobs from person order by name, id limit 4;
select id, (select group_concat(concat(oname, ' ', year) order by oname) from work, org where pid = person.id and org = oid) as jobs from person order by name, id limit 6;
-- a value that can fail keeps the scan unfiltered
-- @regex("Runtime Filter Probe: work.pid", false)
explain select id, (select group_concat(concat(org, 10 / (year - 1990)) order by org) from work where pid = person.id) as q from person order by name, id limit 4;
-- an inner join to a grouped input, and HAVING on the groups
select p.id, t.n from (select id from person where id in (1, 2, 5, 9) ) p join (select pid, count(*) as n from mail group by pid) t on t.pid = p.id order by p.id;
select p.id, t.n from (select id from person where id < 12) p left join (select pid, count(*) as n from work group by pid having count(*) > 3) t on t.pid = p.id order by p.id;
-- a text key is not filtered through the aggregate
select id, (select sum(v) from tag where code = person.code) as s from person order by id limit 3;
-- union all below the preserved side, and a grouped preserved side
select q.id, (select group_concat(addr order by addr) from mail where pid = q.id) as mails
from (select id from person where id = 3 union all select id from person where id between 4 and 6) q order by q.id limit 3;
select t.k, t.c, (select count(*) from mail where pid = t.k) as n from (select id % 7 as k, count(*) as c from person group by id % 7) t order by t.k limit 7;
drop database runtime_filter_through_aggregate;
