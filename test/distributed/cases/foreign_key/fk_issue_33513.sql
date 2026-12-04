drop database if exists fk_issue_33513;
create database fk_issue_33513;
use fk_issue_33513;
set foreign_key_checks = 1;

-- Nested SET NULL -> UPDATE CASCADE races with a sibling CASCADE DELETE.
create table p_first (id int primary key);
create table a_first (
    id int primary key,
    pid int not null,
    code varchar(20) unique,
    constraint fk_a_first foreign key (pid) references p_first(id) on delete cascade
);
create table b_first (
    id int primary key,
    pid int not null,
    constraint fk_b_first foreign key (pid) references p_first(id) on delete cascade
);
create table a2_first (
    id int primary key,
    code varchar(20) unique,
    constraint fk_a2_first foreign key (code) references a_first(code) on delete set null
);
create table g_first (
    id int primary key,
    bid int null,
    x varchar(20) null,
    key ix (x),
    constraint fk_gb_first foreign key (bid) references b_first(id) on delete cascade,
    constraint fk_ga2_first foreign key (x) references a2_first(code) on update cascade
);
insert into p_first values (1), (2);
insert into a_first values (10, 1, 'A1');
insert into b_first values (20, 1), (30, 2);
insert into a2_first values (100, 'A1');
insert into g_first values (1, 20, 'A1'), (2, 30, 'A1');
delete from p_first where id = 1;
select id, bid, x from g_first order by id;
select id from g_first force index (ix) where x = 'A1';
select count(*) as orphan_count
from g_first g left join b_first b on b.id = g.bid
where g.bid is not null and b.id is null;
select count(*) as orphan_count
from g_first g left join a2_first a2 on a2.code = g.x
where g.x is not null and a2.id is null;

-- Reverse the sibling table creation order; catalog traversal must not change ownership.
create table p_b_first (id int primary key);
create table b_b_first (
    id int primary key,
    pid int not null,
    constraint fk_b_b_first foreign key (pid) references p_b_first(id) on delete cascade
);
create table a_b_first (
    id int primary key,
    pid int not null,
    code varchar(20) unique,
    constraint fk_a_b_first foreign key (pid) references p_b_first(id) on delete cascade
);
create table a2_b_first (
    id int primary key,
    code varchar(20) unique,
    constraint fk_a2_b_first foreign key (code) references a_b_first(code) on delete set null
);
create table g_b_first (
    id int primary key,
    bid int null,
    x varchar(20) null,
    constraint fk_gb_b_first foreign key (bid) references b_b_first(id) on delete cascade,
    constraint fk_ga2_b_first foreign key (x) references a2_b_first(code) on update cascade
);
insert into p_b_first values (1), (2);
insert into a_b_first values (10, 1, 'A1');
insert into b_b_first values (20, 1), (30, 2);
insert into a2_b_first values (100, 'A1');
insert into g_b_first values (1, 20, 'A1'), (2, 30, 'A1');
delete from p_b_first where id = 1;
select id, bid, x from g_b_first order by id;
select count(*) as orphan_count
from g_b_first g left join b_b_first b on b.id = g.bid
where g.bid is not null and b.id is null;
select count(*) as orphan_count
from g_b_first g left join a2_b_first a2 on a2.code = g.x
where g.x is not null and a2.id is null;

drop database fk_issue_33513;
