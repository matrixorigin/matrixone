drop database if exists fk_issue_33500;
create database fk_issue_33500;
use fk_issue_33500;
set foreign_key_checks = 1;

create table p (id int primary key);
create table a (id int primary key, pid int not null,
    foreign key (pid) references p(id) on delete cascade);
create table b (id int primary key, pid int not null,
    foreign key (pid) references p(id) on delete cascade);
create table g (id int primary key, aid int, bid int,
    foreign key (aid) references a(id) on delete set null,
    foreign key (bid) references b(id) on delete set null);
create table g_indexed (id int primary key, aid int, bid int,
    key ia (aid), key iab (aid, bid), unique key ub (bid, id),
    foreign key (aid) references a(id) on delete set null,
    foreign key (bid) references b(id) on delete set null);
create table g_one_path (id int primary key, aid int, key ia (aid),
    foreign key (aid) references a(id) on delete set null);
insert into p values (1), (2);
insert into a values (10, 1), (11, 2);
insert into b values (20, 1), (21, 2);
-- One row matches both branches, two match just one, and one matches neither.
insert into g values (100, 10, 20), (101, 10, 21), (102, 11, 20), (103, 11, 21);
insert into g_indexed select * from g;
insert into g_one_path values (1, 10), (2, 11);
delete from p where id = 1;
select id, aid, bid from g order by id;
select id, aid, bid from g_indexed order by id;
select count(*) as orphans
from g left join a on a.id = g.aid left join b on b.id = g.bid
where (g.aid is not null and a.id is null) or (g.bid is not null and b.id is null);
select count(*) as orphans
from g_indexed g left join a on a.id = g.aid left join b on b.id = g.bid
where (g.aid is not null and a.id is null) or (g.bid is not null and b.id is null);
select count(*) - count(distinct id) as duplicate_keys from g;
select count(*) - count(distinct id) as duplicate_keys from g_indexed;
select id from g_indexed force index (ia) where aid = 10;
select id from g_indexed force index (iab) where aid = 11 order by id;
select id from g_indexed force index (ub) where bid = 21 order by id;
-- The physical secondary key includes the primary key suffix and retains NULL.
select id from g_one_path force index (ia) where aid is null;

drop database fk_issue_33500;
