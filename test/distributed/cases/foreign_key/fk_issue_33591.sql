drop database if exists fk_issue_33591;
create database fk_issue_33591;
use fk_issue_33591;
set foreign_key_checks = 1;

-- 1. MySQL 8.0.46 STORED generated-column FK DDL rules.
create table ddl_p (id int primary key);

-- Direct FK on STORED generated column: SET NULL / UPDATE CASCADE / UPDATE SET NULL fail (3104); DELETE CASCADE / RESTRICT allowed.
create table ddl_a1 (id int primary key, x int, g int generated always as (x * 10) stored, foreign key (g) references ddl_p(id) on delete set null);
create table ddl_a3 (id int primary key, x int, g int generated always as (x * 10) stored, foreign key (g) references ddl_p(id) on update cascade);
create table ddl_a4 (id int primary key, x int, g int generated always as (x * 10) stored, foreign key (g) references ddl_p(id) on update set null);
create table ddl_a2 (id int primary key, x int, g int generated always as (x * 10) stored, foreign key (g) references ddl_p(id) on delete cascade);
create table ddl_a5 (id int primary key, x int, g int generated always as (x * 10) stored, foreign key (g) references ddl_p(id) on delete restrict);

-- Base column of STORED generated column: mutating child FK actions fail (1215); RESTRICT allowed.
create table ddl_b1 (id int primary key, pid int, g int generated always as (pid * 10) stored, foreign key (pid) references ddl_p(id) on delete set null);
create table ddl_b2 (id int primary key, pid int, g int generated always as (pid * 10) stored, foreign key (pid) references ddl_p(id) on delete cascade);
create table ddl_b3 (id int primary key, pid int, g int generated always as (pid * 10) stored, foreign key (pid) references ddl_p(id) on update cascade);
create table ddl_b4 (id int primary key, pid int, g int generated always as (pid * 10) stored, foreign key (pid) references ddl_p(id) on update set null);
create table ddl_b5 (id int primary key, pid int, g int generated always as (pid * 10) stored, foreign key (pid) references ddl_p(id) on delete restrict);

-- ALTER TABLE ADD FK: INPLACE fails with 3192 even under foreign_key_checks=0; COPY fails with 1215.
create table ddl_c1 (id int primary key, pid int, g int generated always as (pid * 10) stored, key (pid));
set foreign_key_checks = 0;
alter table ddl_c1 add constraint fk_c1 foreign key (pid) references ddl_p(id) on delete set null;
set foreign_key_checks = 1;
alter table ddl_c1 algorithm = copy, add constraint fk_c1_copy foreign key (pid) references ddl_p(id) on delete set null;

-- Reverse order: FK first, then ADD STORED generated column fails (1215); dropping FK first allows adding STORED column.
create table ddl_d1 (id int primary key, pid int, constraint fk_d1 foreign key (pid) references ddl_p(id) on delete set null);
alter table ddl_d1 add column g int generated always as (pid * 10) stored;
alter table ddl_d1 drop foreign key fk_d1;
alter table ddl_d1 add column g int generated always as (pid * 10) stored;

-- Transitive dependency: pid -> VIRTUAL v -> STORED s fails (1215).
create table ddl_e1 (id int primary key, pid int, v int generated always as (pid + 1) virtual, s int generated always as (v * 10) stored, foreign key (pid) references ddl_p(id) on delete set null);

-- Parent STORED generated key referenced by child with RESTRICT remains valid.
create table ddl_ps (id int primary key, x int, g int generated always as (x * 10) stored, unique key ug (g));
create table ddl_cs (id int primary key, pg int, foreign key (pg) references ddl_ps(g));

-- 2. Original #33591 repro: ON DELETE SET NULL / REPLACE recomputes dependent VIRTUAL generated columns, with rollback and sibling RESTRICT atomicity.
create table p1 (id int primary key);
create table t1 (
    id int primary key,
    pid int,
    g int generated always as (pid * 10) virtual,
    v int,
    constraint fk_t1_p1 foreign key (pid) references p1(id) on delete set null
);
create table t1_restrict (id int primary key, pid int, foreign key (pid) references p1(id) on delete restrict);
insert into p1 values (1), (2), (3);
insert into t1(id, pid, v) values (1, 1, 100), (2, 1, 200), (3, 2, 300), (4, 3, 400);
insert into t1_restrict values (10, 3);

delete from p1 where id = 1;
-- @session:id=1{
use fk_issue_33591;
select id, pid, g, v from t1 order by id;
select id, (g <=> pid * 10) as matches from t1 order by id;
-- @session}

begin;
delete from p1 where id = 2;
select id, pid, g from t1 where id = 3;
rollback;
-- @session:id=1{
use fk_issue_33591;
select id, pid, g from t1 where id = 3;
-- @session}

delete from p1 where id = 3;
-- @session:id=1{
use fk_issue_33591;
select id, pid, g from t1 where id = 4;
-- @session}

replace into p1 values (2);
-- @session:id=1{
use fk_issue_33591;
select id, pid, g, v from t1 order by id;
-- @session}

-- 3. Chained VIRTUAL generated columns with UNIQUE index, secondary index, CHECK, and NOT NULL.
create table p2 (id int primary key);
create table c2 (
    id int primary key,
    pid int,
    fallback int,
    g1 int generated always as (coalesce(pid, fallback)) virtual,
    g2 int generated always as (g1 * 2) virtual,
    unique key ug1 (g1),
    key ig2 (g2),
    check (g1 >= 0),
    foreign key (pid) references p2(id) on delete set null
);
insert into p2 values (1), (2), (3), (4);
insert into c2(id, pid, fallback) values (1, 1, 10), (2, 2, 10), (3, 3, -5), (4, 4, 4);

delete from p2 where id = 1;
select id, pid, g1, g2 from c2 where id = 1;
select id from c2 force index (ig2) where g2 = 2;
select id from c2 force index (ig2) where g2 = 20;
select id from c2 force index (ug1) where g1 = 10;

-- Unchanged UNIQUE generated value (4 -> 4) must succeed.
delete from p2 where id = 4;
select id, pid, g1, g2 from c2 where id = 4;

-- Colliding UNIQUE generated value rolls back atomically.
delete from p2 where id = 2;
select id, pid, g1, g2 from c2 where id = 2;

-- CHECK failure on recomputed generated value rolls back atomically.
delete from p2 where id = 3;
select id, pid, g1, g2 from c2 where id = 3;

-- NOT NULL generated column becoming NULL rolls back atomically.
create table p2nn (id int primary key);
create table c2nn (
    id int primary key,
    pid int,
    g int generated always as (pid + 1) virtual not null,
    foreign key (pid) references p2nn(id) on delete set null
);
insert into p2nn values (1);
insert into c2nn(id, pid) values (1, 1);
delete from p2nn where id = 1;
select id, pid, g from c2nn;

-- 4. Diamond CASCADE + dual SET NULL and multi-FK REPLACE (combinedSetNull + UNIQUE generated column).
create table dp (id int primary key);
create table da (id int primary key, pid int, foreign key (pid) references dp(id) on delete cascade);
create table db (id int primary key, pid int, foreign key (pid) references dp(id) on delete cascade);
create table dchild (
    id int primary key,
    aid int,
    bid int,
    g int generated always as (coalesce(aid, 0) * 100 + coalesce(bid, 0)) virtual,
    unique key ug (g),
    foreign key (aid) references da(id) on delete set null,
    foreign key (bid) references db(id) on delete set null
);
insert into dp values (1), (2);
insert into da values (10, 1), (11, 2);
insert into db values (20, 1), (21, 2);
insert into dchild(id, aid, bid) values (100, 10, 20), (101, 10, 21), (102, 11, 20);
delete from dp where id = 1;
select id, aid, bid, g from dchild order by id;

create table rp2 (id int primary key);
create table rc2 (
    id int primary key,
    p1 int,
    p2 int,
    fb int,
    g int generated always as (coalesce(p1, fb) + coalesce(p2, 0)) virtual,
    unique key ug (g),
    foreign key (p1) references rp2(id) on delete set null,
    foreign key (p2) references rp2(id) on delete set null
);
insert into rp2 values (1), (2);
insert into rc2(id, p1, p2, fb) values (1, 1, null, 1), (2, 2, 1, 1);
replace into rp2 values (1);
select id, p1, p2, g from rc2 order by id;
replace into rp2 values (2);
select id, p1, p2, g from rc2 order by id;

-- 5. Ordinary FK cascade alongside VIRTUAL generated columns and index updates.
create table mix_p (id int primary key);
create table mix_mid (
    id int primary key,
    pid int,
    tag int,
    g int generated always as (coalesce(pid, 99) + tag) virtual,
    unique key up (pid, tag),
    key ig (g),
    foreign key (pid) references mix_p(id) on delete set null
);
create table mix_leaf (
    id int primary key,
    lp int,
    ltag int,
    lg int generated always as (coalesce(lp, 50) + ltag) virtual,
    foreign key (lp, ltag) references mix_mid(pid, tag) on update cascade
);
insert into mix_p values (1), (2);
insert into mix_mid(id, pid, tag) values (1, 1, 5), (2, 2, 6);
insert into mix_leaf(id, lp, ltag) values (10, 1, 5), (20, 2, 6);
delete from mix_p where id = 1;
select id, pid, tag, g from mix_mid order by id;
select id, lp, ltag, lg from mix_leaf order by id;
select id from mix_mid force index (ig) where g = 104;
replace into mix_p values (2);
select id, pid, tag, g from mix_mid order by id;
select id, lp, ltag, lg from mix_leaf order by id;

-- 6. Composite parent key UNIQUE(pid, g) where STORED g does not depend on pid must still propagate CASCADE.
create table comp_p (id int primary key);
create table comp_mid (
    id int primary key,
    pid int,
    x int,
    g int generated always as (x * 10) stored,
    unique key u_pid_g (pid, g),
    foreign key (pid) references comp_p(id) on delete set null
);
create table comp_leaf (
    id int primary key,
    a int,
    b int,
    foreign key (a, b) references comp_mid(pid, g) on update cascade
);
insert into comp_p values (1), (2);
insert into comp_mid(id, pid, x) values (1, 1, 7), (2, 2, 8);
insert into comp_leaf values (10, 1, 70), (20, 2, 80);
delete from comp_p where id = 1;
select id, pid, g from comp_mid order by id;
select id, a, b from comp_leaf order by id;

-- 7. Outgoing FK on recomputed VIRTUAL generated column enforces parent existence on DELETE & REPLACE.
create table out_p (id int primary key);
create table out_q (id int primary key);
create table out_c (
    id int primary key,
    pid int,
    g int generated always as (coalesce(pid, 99)) virtual,
    foreign key (pid) references out_p(id) on delete set null,
    foreign key (g) references out_q(id) on delete restrict
);
insert into out_p values (1), (2);
insert into out_q values (1), (2);
insert into out_c(id, pid) values (10, 1), (20, 2);
delete from out_p where id = 1;
select id, pid, g from out_c order by id;
replace into out_p values (2);
select id, pid, g from out_c order by id;
insert into out_q values (99);
delete from out_p where id = 1;
replace into out_p values (2);
select id, pid, g from out_c order by id;

-- 8. foreign_key_checks=0 rejects invalid child at CREATE TABLE time, and dual-role STORED s1->s2 rejects DELETE CASCADE.
set foreign_key_checks = 0;
create table fwd_bad_base (id int primary key, pid int, g int generated always as (pid * 10) stored, foreign key (pid) references fwd_missing_p(id) on delete set null);
create table fwd_bad_gen (id int primary key, x int, g int generated always as (x * 10) stored, foreign key (g) references fwd_missing_p(id) on update cascade);
set foreign_key_checks = 1;
create table fwd_missing_p (id int primary key);
create table ddl_dual_s (id int primary key, x int, s1 int generated always as (x + 1) stored, s2 int generated always as (s1 * 10) stored, foreign key (s1) references fwd_missing_p(id) on delete cascade);

-- 9. Self-referencing DELETE recomputing VIRTUAL g to the deleted parent key fails atomically, while pointing to a surviving row succeeds.
create table sr_c (
    id int primary key,
    pid int,
    fb int,
    g int generated always as (case when pid is null then fb else null end) virtual,
    foreign key (pid) references sr_c(id) on delete set null,
    foreign key (g) references sr_c(id) on delete restrict
);
insert into sr_c(id, pid, fb) values (99, null, null), (10, 99, 99);
delete from sr_c where id = 99;
select id, pid, fb, g from sr_c order by id;
update sr_c set fb = 10 where id = 10;
delete from sr_c where id = 99;
select id, pid, fb, g from sr_c order by id;

-- 10. REPLACE where parent rq_q(99) undergoes sibling ON DELETE SET NULL survives and satisfies rq_c.g = 99.
create table rq_p (id int primary key);
create table rq_q (id int primary key, owner int, foreign key (owner) references rq_p(id) on delete set null);
create table rq_c (
    id int primary key,
    pid int,
    g int generated always as (coalesce(pid, 99)) virtual,
    foreign key (pid) references rq_p(id) on delete set null,
    foreign key (g) references rq_q(id) on delete restrict
);
insert into rq_p values (1);
insert into rq_q values (1, null), (99, 1);
insert into rq_c(id, pid) values (10, 1);
replace into rq_p values (1);
select id, owner from rq_q order by id;
select id, pid, g from rq_c order by id;

-- 11. REPLACE where parent rq2_q(99) is deleted by a SECOND ON DELETE CASCADE edge fails 1452 and rolls back.
create table rq2_p (id int primary key);
create table rq2_q (
    id int primary key,
    pa int,
    pb int,
    foreign key (pa) references rq2_p(id) on delete cascade,
    foreign key (pb) references rq2_p(id) on delete cascade
);
create table rq2_c (
    id int primary key,
    pid int,
    g int generated always as (coalesce(pid, 99)) virtual,
    foreign key (pid) references rq2_p(id) on delete set null,
    foreign key (g) references rq2_q(id) on delete restrict
);
insert into rq2_p values (1);
insert into rq2_q values (1, null, null), (99, null, 1);
insert into rq2_c(id, pid) values (10, 1);
replace into rq2_p values (1);
select id, pa, pb from rq2_q order by id;
select id, pid, g from rq2_c order by id;

-- 12. REPLACE cross-parent diamond CASCADE -> SET NULL with UNIQUE(g) keeps base table and hidden unique index consistent.
create table rd_p (id int primary key);
create table rd_a (id int primary key, pid int, foreign key (pid) references rd_p(id) on delete cascade);
create table rd_b (id int primary key, pid int, foreign key (pid) references rd_p(id) on delete cascade);
create table rd_c (
    id int primary key,
    aid int,
    bid int,
    g int generated always as (coalesce(bid, 0)) virtual,
    unique key ug (g),
    foreign key (aid) references rd_a(id) on delete set null,
    foreign key (bid) references rd_b(id) on delete set null
);
insert into rd_p values (1), (2);
insert into rd_a values (10, 1), (11, 2);
insert into rd_b values (20, 1), (21, 2);
insert into rd_c(id, aid, bid) values (100, null, 20), (101, 11, 21);
replace into rd_p values (1);
select id, aid, bid, g from rd_c order by id;
select id from rd_c where g = 0;
select id from rd_c where g = 20;
insert into rd_c(id, aid, bid) values (102, null, null);
delete from rd_c where id = 100;
replace into rd_p values (2);
select id, aid, bid, g from rd_c order by id;
select id from rd_c where g = 0;

-- 13. Self-referencing mixed TIME precision (TIME(3) -> TIME(0)) succeeds on surviving parent and rejects missing parent; cross-table rejects.
create table tm_p (id int primary key);
create table tm_c (
    id time(0) primary key,
    pid int,
    fb time(3),
    g time(3) generated always as (case when pid is null then fb else null end) virtual,
    foreign key (pid) references tm_p(id) on delete set null,
    foreign key (g) references tm_c(id) on delete restrict
);
insert into tm_p values (1), (2), (3);
insert into tm_c(id, pid, fb) values ('01:02:03', null, null), ('02:03:04', 1, '01:02:03.000'), ('03:04:05', 2, '01:02:03.000'), ('04:05:06', 3, '09:09:09.000');
delete from tm_p where id = 1;
replace into tm_p values (2);
delete from tm_p where id = 3;
select id, pid, fb, g from tm_c order by id;

create table tm_x_parent (id time(0) primary key);
create table tm_x_p (id int primary key);
create table tm_x_c (
    id int primary key,
    pid int,
    fb time(3),
    g time(3) generated always as (case when pid is null then fb else null end) virtual,
    foreign key (pid) references tm_x_p(id) on delete set null,
    foreign key (g) references tm_x_parent(id) on delete restrict
);
insert into tm_x_parent values ('01:02:03');
insert into tm_x_p values (1);
insert into tm_x_c(id, pid, fb) values (10, 1, '01:02:03.000');
delete from tm_x_p where id = 1;
select id, pid, fb, g from tm_x_c order by id;

-- 14. REPLACE merges same-parent SET NULL matches by row and excludes CASCADE-owned rows.
create table fk33591_overlap_p (id int primary key);
create table fk33591_overlap_c (id int primary key, a int, b int, c int, key sk_a (a), key sk_b (b), foreign key (a) references fk33591_overlap_p(id) on delete set null, foreign key (b) references fk33591_overlap_p(id) on delete set null, foreign key (c) references fk33591_overlap_p(id) on delete cascade);
insert into fk33591_overlap_p values (1), (2);
insert into fk33591_overlap_c values (10, 1, 2, 2), (11, 2, 1, 2), (12, 1, 1, null), (20, 2, 2, 1), (30, 1, 1, 1), (40, 2, 2, 2);
replace into fk33591_overlap_p values (1);
select id, a, b, c from fk33591_overlap_c order by id;

drop database fk_issue_33591;
