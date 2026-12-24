-- @suite
-- @case
-- @desc: wide group columns of a table are read after ORDER BY ... LIMIT (late group fetch)
-- @label:bvt

drop database if exists late_group_fetch;
create database late_group_fetch;
use late_group_fetch;

-- The rule applies when the table holds at least 2 x 8192 x LIMIT rows: with
-- 40,000 customers to LIMIT 1 and 2, not to LIMIT 3.
create table cust (id int primary key, name varchar(40), addr varchar(60), nk int, cm varchar(100));
create table nat (nk int primary key, nn varchar(25));
create table ord (oid int primary key, cid int, amt decimal(15, 2));
insert into nat select result, concat('nation-', result) from generate_series(0, 9) g;
insert into cust select result, if(result % 7 = 0, null, concat('name-', result)), concat('addr-', result % 50),
    if(result % 11 = 0, null, result % 10), if(result % 5 = 0, null, repeat('c', result % 30))
    from generate_series(1, 40000) g;
-- Orders without a customer (NULL and unknown keys) and customers without orders.
insert into ord select result, if(result % 13 = 0, null, if(result % 17 = 0, 99999, (result * 7) % 39000 + 1)),
    (result % 97) * 1.5 from generate_series(1, 120000) g;
select mo_ctl('dn', 'flush', 'late_group_fetch.cust');
select mo_ctl('dn', 'flush', 'late_group_fetch.ord');
-- @wait_expect(1, 30)
select table_name, table_cnt from table_stats('late_group_fetch.cust') g;

-- Applies: a second scan of cust reads the wide columns of the top rows.
explain select c.id, c.name, sum(o.amt) t, n.nn, c.addr, c.cm from cust c, ord o, nat n
where c.id = o.cid and c.nk = n.nk group by c.id, c.name, n.nn, c.addr, c.cm order by t desc, c.id limit 2;

-- Does not apply: LIMIT above the size rule, a wide column in ORDER BY, cust
-- on the NULL side of an outer join, and the switch off.
explain select c.id, c.name, sum(o.amt) t, n.nn, c.addr, c.cm from cust c, ord o, nat n
where c.id = o.cid and c.nk = n.nk group by c.id, c.name, n.nn, c.addr, c.cm order by t desc, c.id limit 3;
explain select c.id, c.name, sum(o.amt) t, n.nn, c.addr, c.cm from cust c, ord o, nat n
where c.id = o.cid and c.nk = n.nk group by c.id, c.name, n.nn, c.addr, c.cm order by t desc, c.name limit 2;
explain select c.id, c.name, c.addr, count(o.oid) k from ord o left join cust c on c.id = o.cid
group by c.id, c.name, c.addr order by k desc, c.id limit 2;
set optimizer_hints = 'lateGroupFetch=1';
explain select c.id, c.name, sum(o.amt) t, n.nn, c.addr, c.cm from cust c, ord o, nat n
where c.id = o.cid and c.nk = n.nk group by c.id, c.name, n.nn, c.addr, c.cm order by t desc, c.id limit 2;
set optimizer_hints = '';

-- Results, each with the rule on; the same statements with the switch off
-- below must return the same rows.
select c.id, c.name, sum(o.amt) t, n.nn, c.addr, c.cm from cust c, ord o, nat n
where c.id = o.cid and c.nk = n.nk group by c.id, c.name, n.nn, c.addr, c.cm order by t desc, c.id limit 2;
select c.id, c.name, sum(o.amt) t, c.addr from cust c, ord o, nat n
where c.id = o.cid and c.nk = n.nk group by c.id, c.name, c.addr, n.nn order by t desc, c.id limit 2 offset 5;
select c.id, upper(c.name), c.name, concat(c.addr, '/', c.cm), count(*) k from cust c, ord o, nat n
where c.id = o.cid and c.nk = n.nk group by c.id, c.name, c.addr, c.cm, n.nn having count(*) > 3 order by k desc, c.id limit 2;
select c.id, c.cm, c.name, n.nn, min(o.amt) m from cust c, ord o, nat n
where c.id = o.cid and c.nk = n.nk group by c.id, c.cm, c.name, n.nn order by m, c.id limit 2;
select c1.id, c1.name, c1.addr, c2.cm, n.nn, sum(o.amt) t from cust c1, cust c2, ord o, nat n
where c1.id = o.cid and c2.id = o.cid and c1.nk = n.nk group by c1.id, c1.name, c1.addr, c2.cm, n.nn order by t desc, c1.id limit 1;
set optimizer_hints = 'lateGroupFetch=1';
select c.id, c.name, sum(o.amt) t, n.nn, c.addr, c.cm from cust c, ord o, nat n
where c.id = o.cid and c.nk = n.nk group by c.id, c.name, n.nn, c.addr, c.cm order by t desc, c.id limit 2;
select c.id, c.name, sum(o.amt) t, c.addr from cust c, ord o, nat n
where c.id = o.cid and c.nk = n.nk group by c.id, c.name, c.addr, n.nn order by t desc, c.id limit 2 offset 5;
select c.id, upper(c.name), c.name, concat(c.addr, '/', c.cm), count(*) k from cust c, ord o, nat n
where c.id = o.cid and c.nk = n.nk group by c.id, c.name, c.addr, c.cm, n.nn having count(*) > 3 order by k desc, c.id limit 2;
select c.id, c.cm, c.name, n.nn, min(o.amt) m from cust c, ord o, nat n
where c.id = o.cid and c.nk = n.nk group by c.id, c.cm, c.name, n.nn order by m, c.id limit 2;
select c1.id, c1.name, c1.addr, c2.cm, n.nn, sum(o.amt) t from cust c1, cust c2, ord o, nat n
where c1.id = o.cid and c2.id = o.cid and c1.nk = n.nk group by c1.id, c1.name, c1.addr, c2.cm, n.nn order by t desc, c1.id limit 1;
set optimizer_hints = '';

-- The fetch reads the transaction's own writes in the statement's snapshot.
begin;
update cust set name = concat('upd-', id), cm = 'changed' where id % 3 = 0 or id = 1226;
delete from cust where id % 19 = 0;
insert into cust values (40001, 'new-40001', 'a', 1, 'x');
insert into ord select 200000 + result, 40001, 900 from generate_series(1, 5) g;
select c.id, c.name, sum(o.amt) t, n.nn, c.cm from cust c, ord o, nat n
where c.id = o.cid and c.nk = n.nk group by c.id, c.name, n.nn, c.cm order by t desc, c.id limit 2;
set optimizer_hints = 'lateGroupFetch=1';
select c.id, c.name, sum(o.amt) t, n.nn, c.cm from cust c, ord o, nat n
where c.id = o.cid and c.nk = n.nk group by c.id, c.name, n.nn, c.cm order by t desc, c.id limit 2;
set optimizer_hints = '';
rollback;

-- A prepared statement keeps its plan after the table shrinks: every fetched
-- row still belongs to its group.
prepare s from 'select c.id, c.name, sum(o.amt) t, n.nn, c.addr from cust c, ord o, nat n where c.id = o.cid and c.nk = n.nk group by c.id, c.name, n.nn, c.addr order by t desc, c.id limit 2';
execute s;
delete from cust where id > 100;
execute s;
deallocate prepare s;

drop database late_group_fetch;
