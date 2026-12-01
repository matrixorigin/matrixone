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
create table g_indexed (id int primary key, aid int, bid int, payload bf16,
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
insert into g_indexed select id, aid, bid, case id when 100 then 1.5 when 101 then -2.25 when 102 then null else 4 end from g;
insert into g_one_path values (1, 10), (2, 11);
delete from p where id = 1;
select id, aid, bid from g order by id;
select id, aid, bid, cast(payload as double) as payload from g_indexed order by id;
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

-- Direct and recursive actions converge at different depths. CASCADE on a
-- composite key must preserve the component that the parent did not change.
create table root_keys (k int primary key);
create table mid_keys (id int primary key, x int, tag int, y int unique,
    unique key ux (x, tag),
    foreign key (x) references root_keys(k) on delete set null,
    foreign key (y) references root_keys(k) on delete set null);
create table leaf_keys (id int primary key, x int, tag int, y int, z int,
    key ix (x, tag), unique key lid_x (id, x),
    foreign key (x, tag) references mid_keys(x, tag) on update cascade,
    foreign key (y) references mid_keys(y) on update cascade,
    foreign key (z) references root_keys(k) on delete set null,
    foreign key (x) references root_keys(k) on delete set null);
create table tips (id int primary key, leaf_id int, x int,
    foreign key (leaf_id, x) references leaf_keys(id, x) on update set null);
insert into root_keys values (100), (101), (200), (201);
insert into mid_keys values (1, 100, 7, 200), (2, 101, 8, 201);
insert into leaf_keys values (1, 100, 7, 200, 100), (2, 100, 7, 201, 101),
    (3, 101, 8, 200, 201), (4, 101, 8, 201, 201);
insert into tips values (10, 1, 100), (20, 3, 101);
delete from root_keys where k in (100, 200);
select id, x, tag, y from mid_keys order by id;
select id, x, tag, y, z from leaf_keys order by id;
select id, leaf_id, x from tips order by id;
select count(*) - count(distinct id) as duplicate_keys from leaf_keys;
select id from leaf_keys force index (ix) where x = 101 and tag = 8 order by id;

-- A surviving row receives both a direct SET NULL and an ON UPDATE CASCADE
-- from a different row in the same table. The cascade changes one key part.
create table self_keys (id int primary key, a int, tag int, b int, ref_a int, ref_tag int, kill_key int,
    unique key ua (a, tag), key iref (ref_a, ref_tag),
    foreign key (a) references root_keys(k) on delete set null,
    foreign key (b) references root_keys(k) on delete set null,
    foreign key (ref_a, ref_tag) references self_keys(a, tag) on update cascade,
    foreign key (kill_key) references root_keys(k) on delete cascade);
insert into root_keys values (300), (301), (302);
insert into self_keys values (1, 300, 7, 301, null, null, null), (3, 302, 9, 302, null, null, null);
insert into self_keys values (2, null, 8, 300, 300, 7, null), (4, null, 10, 302, 302, 9, null),
    (5, null, 11, 300, 300, 7, 301);
delete from root_keys where k in (300, 301);
select row_count() as deleted_roots;
select id, a, tag, b, ref_a, ref_tag from self_keys order by id;
select count(*) as orphans from self_keys c left join self_keys p on c.ref_a = p.a and c.ref_tag = p.tag
where c.ref_a is not null and c.ref_tag is not null and p.id is null;
select id from self_keys force index (iref) where ref_a = 300 and ref_tag = 7 order by id;
select id from self_keys force index (iref) where ref_a is null and ref_tag = 7 order by id;

-- The same FK can be visited twice when each hop nulls a different column.
create table self_chain (id int primary key, a int, b int, c int,
    d int, unique key uad (a, d), unique key ub (b),
    foreign key (a) references root_keys(k) on delete set null,
    foreign key (b, c) references self_chain(a, d) on update cascade,
    foreign key (d) references self_chain(b) on update cascade);
insert into root_keys values (400), (401), (402);
insert into self_chain values (0, null, 500, null, null);
insert into self_chain values (1, 400, null, null, 500);
insert into self_chain values (2, 401, 400, 500, null);
insert into self_chain values (3, 402, null, null, 400);
insert into self_chain values (4, null, 402, 400, null);
delete from root_keys where k = 400;
select * from self_chain order by id;

-- If an update path repeats the same null assignment, reject it atomically.
create table self_cycle (id int primary key, a int, b int, c int,
    d int, unique key uad (a, d), unique key ub (b),
    foreign key (a) references root_keys(k) on delete set null,
    foreign key (b, c) references self_cycle(a, d) on update set null,
    foreign key (d) references self_cycle(b) on update cascade);
insert into root_keys values (413), (414);
delete from root_keys where k = 999;
select row_count() as deleted_roots;
delete from root_keys where k = 413;
select row_count() as deleted_roots;
insert into self_cycle values (5, 414, null, null, null);
delete from root_keys where k = 414;
select a from self_cycle where id = 5;
delete from self_cycle where id = 5;
insert into root_keys values (410), (411), (412);
insert into self_cycle values (0, null, 500, null, null);
insert into self_cycle values (1, 410, null, null, 500);
insert into self_cycle values (2, 411, 410, 500, null);
insert into self_cycle values (3, 412, null, null, 410);
insert into self_cycle values (4, null, 412, 410, null);
delete from root_keys where k = 410;
select k from root_keys where k = 410;
select * from self_cycle order by id;

-- The terminal row is explicitly deleted, so the surviving prefix can complete.
delete p, c from root_keys p join self_cycle c on c.id = 4 where p.k = 410;
select * from self_cycle order by id;
drop database fk_issue_33500;
