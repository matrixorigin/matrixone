drop database if exists early_filter_fallbacks;
create database early_filter_fallbacks;
use early_filter_fallbacks;

-- Committed small batches remain in partition state. Exercise OR union and
-- overlapping branches without relying on persisted block filtering.
create table committed_spk(pk int primary key, v int);
insert into committed_spk values
    (1, 1), (2, 2), (3, 3), (4, 4), (5, 5),
    (6, 6), (7, 7), (8, 8), (9, 9), (10, 10);
select pk from committed_spk
where pk = 1 or pk between 3 and 5 or pk in (8, 9)
order by pk;
select pk from committed_spk
where pk between 2 and 6 or pk between 4 and 8
order by pk;

-- Nullable IN constants require a writable copy before PK filter normalization.
select pk from committed_spk where pk in (3, 1, null, 3) order by pk;
select pk from committed_spk where pk in (3, 1, 3) order by pk;
select pk from committed_spk where pk in (11, null, 11) order by pk;

-- Once persisted, an unsupported conjunct must not discard the supported PK
-- range from early object/block filtering. The residual evaluates both terms.
-- @ignore:0
select mo_ctl('dn', 'flush', 'early_filter_fallbacks.committed_spk');
-- Prove that all rows reached persisted objects before exercising the persisted
-- reader path; a fixed delay did not establish that precondition.
-- @wait_expect(1, 10)
select sum(rows_cnt) from metadata_scan('early_filter_fallbacks.committed_spk', 'pk') g;
select pk from committed_spk
where pk between 2 and 8 and abs(v - 5) >= 2
order by pk;

-- More than four compound-PK prefixes used to make MemPKFilter fail open.
create table committed_cpk(a varchar(20), b int, v int, primary key(a, b));
insert into committed_cpk values
    ('p1', 1, 1), ('p2', 2, 2), ('p3', 3, 3), ('p4', 4, 4),
    ('p5', 5, 5), ('p6', 6, 6), ('p7', 7, 7), ('p8', 8, 8);
select a, b from committed_cpk
where a in ('p1', 'p2', 'p3', 'p4', 'p5', 'p6')
order by a, b;
select a, b from committed_cpk
where a in ('p1', 'p2', 'p3', 'p4', 'p5', 'p6', 'p6', null)
order by a, b;
select a, b from committed_cpk
where a = 'p1' or a between 'p3' and 'p5' or a in ('p7', 'p8')
order by a, b;

-- The same predicates must filter uncommitted workspace batches without a
-- mutable lazy cache or a threshold-based full pass-through.
create table workspace_cpk(a varchar(20), b int, v int, primary key(a, b));
begin;
insert into workspace_cpk values
    ('p1', 1, 1), ('p2', 2, 2), ('p3', 3, 3), ('p4', 4, 4),
    ('p5', 5, 5), ('p6', 6, 6), ('p7', 7, 7), ('p8', 8, 8);
select a, b from workspace_cpk
where a in ('p1', 'p2', 'p3', 'p4', 'p5', 'p6')
order by a, b;
select a, b from workspace_cpk
where a = 'p1' or a between 'p3' and 'p5' or a in ('p7', 'p8')
order by a, b;
rollback;
select count(*) from workspace_cpk;

-- Keep the in-memory checks above, then force persisted workspace writes and
-- distributed scans. Only the initiating CN can enumerate these new objects.
set @saved_optimizer_hints = @@session.optimizer_hints;
set session optimizer_hints = 'execType=2';
insert into workspace_cpk values ('p0', 0, 0);
begin;
insert into workspace_cpk values
    ('p1', 1, 1), ('p2', 2, 2), ('p3', 3, 3), ('p4', 4, 4),
    ('p5', 5, 5), ('p6', 6, 6), ('p7', 7, 7), ('p8', 8, 8);
select a, b from workspace_cpk
where a in ('p1', 'p2', 'p3', 'p4', 'p5', 'p6')
order by a, b;
select a, b from workspace_cpk where abs(v) between 3 and 5 order by a, b;
delete from workspace_cpk where a = 'p2' and b = 2;
select a, b from workspace_cpk where a in ('p1', 'p2', 'p3') order by a, b;
rollback;
select a, b from workspace_cpk order by a, b;
begin;
insert into workspace_cpk values ('p1', 1, 1), ('p2', 2, 2);
commit;
select a, b from workspace_cpk where a in ('p0', 'p1', 'p2') order by a, b;
set session optimizer_hints = @saved_optimizer_hints;

create table replay_eq(id int not null auto_increment, c int, key xid(id));
insert into replay_eq values (1,10),(2,20);
set @flushed = (select mo_ctl('dn','flush','early_filter_fallbacks.replay_eq'));
insert into replay_eq values (2,21),(3,30),(4,40);
prepare replay_query from 'select c from replay_eq where id = ?';
set @k = 1;
execute replay_query using @k;
set @k = 3;
execute replay_query using @k;
set @k = 5;
execute replay_query using @k;
set @k = null;
execute replay_query using @k;
set @k = 1;
execute replay_query using @k;
deallocate prepare replay_query;
begin;
insert into replay_eq values (2,22);
select c from replay_eq where id = 2 order by c limit 3;
delete from replay_eq where c = 21;
select c from replay_eq where id = 2 order by c;
rollback;
alter table replay_eq add column extra int;
insert into replay_eq values (5,50,7);
select c from replay_eq where extra = 7;
alter table replay_eq drop column extra;
select c from replay_eq where id = 2 order by c;
create table replay_chunks(id int not null auto_increment, k int, c int, key xid(id));
insert into replay_chunks select result, result % 3, result from generate_series(1,1024) g;
insert into replay_chunks values (257,1,2000),(1,0,2001);
select c from replay_chunks where id = 257 order by c;
select c from replay_chunks where id = 1024;
select c from replay_chunks where id = 1025;
delete from replay_chunks where c = 257;
select c from replay_chunks where id = 257;
set @flushed = (select mo_ctl('dn','flush','early_filter_fallbacks.replay_chunks'));
insert into replay_chunks values (1,2,2002);
select c from replay_chunks where id = 1 order by c;
drop database early_filter_fallbacks;
