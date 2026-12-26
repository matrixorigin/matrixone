-- @suite

-- @case
-- @desc: REPLACE conflict lookup with a primary key and a secondary unique key
-- @label:bvt
drop database if exists replace_conflict_lookup_27141;
create database replace_conflict_lookup_27141;
use replace_conflict_lookup_27141;

create table replace_record (
    id bigint primary key,
    external_key varchar(80) not null unique,
    payload varchar(120) not null,
    revision int not null
);
insert into replace_record values
    (1, 'key-1', 'initial', 0),
    (2, 'key-2', 'initial', 0),
    (3, 'key-3', 'initial', 0),
    (4, 'key-4', 'initial', 0),
    (5, 'key-5', 'initial', 0),
    (6, 'key-6', 'initial', 0);

begin;
-- Both constraints find the same old row; it must be deleted only once.
replace into replace_record values (1, 'key-1', 'replaced-same-row', 1);
select row_count();

-- The PK and UK find different old rows; both must be deleted before inserting once.
replace into replace_record values (2, 'key-3', 'replaced-split-row', 1);
select row_count();

-- Only the PK finds an old row; the UK branch is unmatched.
replace into replace_record values (4, 'key-8', 'replaced-pk-only', 1);
select row_count();

-- Only the UK finds an old row; the PK branch is unmatched.
replace into replace_record values (7, 'key-5', 'replaced-uk-only', 1);
select row_count();

-- No constraint finds an old row.
replace into replace_record values (10, 'key-10', 'replaced-insert-only', 1);
select row_count();

-- A VALUES batch mixes replacement and insertion in the same transaction.
replace into replace_record values
    (6, 'key-6', 'replaced-batch-conflict', 1),
    (9, 'key-9', 'replaced-batch-insert', 1);
select row_count();

-- The last row claiming the unique key wins.
replace into replace_record values
    (11, 'key-11', 'replaced-duplicate-first', 1),
    (12, 'key-11', 'replaced-duplicate-last', 1);
select id, payload from replace_record where external_key = 'key-11';
commit;

select count(*) as total,
       sum(case when revision = 1 then 1 else 0 end) as replaced,
       sum(case when payload like 'replaced-%' then 1 else 0 end) as payload_replaced
from replace_record;
select * from replace_record order by id;


-- A displaced input still removes an earlier row. Its old key becomes reusable.
create table chain (id int primary key, u int unique, v int not null, key ix(v));
insert into chain values (9,10,90),(8,80,80);
begin;
replace into chain values (1,10,1),(2,10,2),(2,20,3);
select row_count();
select * from chain order by id;
insert into chain values (1,10,4);
select id from chain force index (ix) where v in (1,2,3,4,90) order by id;
rollback;

-- Both survivors hit one stored row. Count that physical delete only once.
replace into chain values (9,11,1),(1,10,2);
select row_count();

-- Rotating two unique keys deletes each old row once. The table size stays constant.
begin;
replace into chain values (9,10,4),(1,11,5);
select row_count();
select count(*) from chain;
select * from chain order by id;
rollback;

-- An invalid middle input must abort the statement even if it loses.
replace into chain values (1,10,1),(2,10,null),(2,20,3);
select * from chain order by id;

-- Opposite key orders must agree. A NULL part exempts only that key.
create table forward_keys (a int,b int,c int,unique(a),unique(b,c));
create table reverse_keys (a int,b int,c int,unique(b,c),unique(a));
create table src (seq int primary key,a int,b int,c int);
insert into src values (3,2,20,1),(1,1,10,1),(2,2,10,1),(4,null,20,null),(5,null,20,null);
replace into forward_keys select a,b,c from src order by seq;
select count(*),sum(a),sum(b),sum(c) from forward_keys;
replace into reverse_keys select a,b,c from src order by seq;
select count(*),sum(a),sum(b),sum(c) from reverse_keys;

-- Repeated matches on b delete one stored row, whether or not a is known to be NULL at plan time.
create table one_active (a int unique, b int unique, payload int);
insert into one_active values (99,1,5);
begin;
replace into one_active values (null,1,100),(null,1,200);
select row_count();
select * from one_active;
insert into one_active values (99,2,300);
rollback;
replace into one_active values (cast(null as signed),1,100),(cast(null as signed),1,200);
select row_count();
select * from one_active;

-- When all unique keys are inactive, ordinary indexes have inserts only.
create table no_active (a int unique, b int, v int, key ix(b,v));
replace into no_active(b,v) values (1,10),(1,10),(1,20);
select row_count();
select v,count(*) from no_active force index(ix) where b=1 group by v order by v;

-- The incoming NULL releases the stored prefix, even on the PK-only path.
create table old_prefix (i int primary key,a varchar(20),unique key uk(a(2)));
insert into old_prefix values (1,'ABC');
replace into old_prefix values (1,null),(1,null);
select row_count();
insert into old_prefix values (2,'ABZ');
select * from old_prefix order by i;

-- PRE_INSERT must see (b,seq,a), even though the scan delivers (seq,a,b).
-- The NULL in a is valid and must not be checked as part of the composite PK.
create table reordered (b int,seq int,a int,primary key(b,seq));
replace into reordered select b,seq,a from src where seq in (1,4);
select * from reordered order by seq;
insert into reordered select b,seq,a from src where seq in (1,4) on duplicate key update a=coalesce(values(a),-1);
select * from reordered order by seq;

-- A delete-only action must use the stored partition, even when no partition accepts NULL.
create table routed (g int,i int,u int,primary key(g,i),unique(g,u)) partition by list(g) (partition pa values in (1,2),partition pb values in (3,4));
insert into routed values (1,9,10),(4,9,10);
replace into routed values (4,1,10),(4,2,10),(4,2,20);
select row_count();
insert into routed values (4,1,10);
select * from routed order by g,i;

-- A paired action, a delete-only victim and an insert-only row share one batch.
replace into routed values (1,9,11),(4,3,20),(4,4,40);
select row_count();
select * from routed order by g,i;

-- An unchanged PK can move partitions when the routing column is independent.
create table moving (g int,i int primary key,u int unique) partition by list(g) (partition pa values in (1,2),partition pb values in (3,4));
insert into moving values (1,1,10),(2,2,20);
replace into moving values (3,1,20),(4,3,30);
select row_count();
select * from moving order by i;

-- With UNIQUE(u) inactive the PK scan must still capture the old partition.
-- The unmatched insert has no stored route and neither partition accepts NULL.
replace into moving values (1,1,null),(2,1,null),(4,4,null);
select row_count();
select * from moving order by i;

-- A full scan can see a row written to the wrong partition. Check pruned reads
-- and reuse the released unique key after both forms of NULL.
create table pruned (g int,i int primary key,u int unique,v int) partition by list(g) (partition pa values in (1,2),partition pb values in (3,4));
insert into pruned values (1,1,1,9);
-- The losing row still claims the stored u=1. Reject it before deleting anything.
replace into pruned values (7,2,1,11),(4,2,2,12);
select * from pruned;

-- The same rule covers ordered SELECT inputs on RANGE partitions.
create table route_guard_range (g int, i int primary key, u int unique)
partition by range(g) (partition pa values less than (3), partition pb values less than (5));
create table route_guard_source (seq int primary key, g int, i int, u int);
insert into route_guard_range values (3,7,40);
insert into route_guard_source values (1,8,9,40),(2,1,9,50);
replace into route_guard_range select g,i,u from route_guard_source order by seq;
select * from route_guard_range order by i;
select count(*) from route_guard_range where u=40;

-- A heap with one active UNIQUE key must also validate before arbitration.
create table route_guard_heap (u int unique, g int)
partition by list(g) (partition pa values in (1,2), partition pb values in (3,4));
insert into route_guard_heap values (40,3);
replace into route_guard_heap values (40,8),(40,1);
select * from route_guard_heap order by u;

-- Legal displaced inputs still remove the stored victim.
create table route_guard_valid (g int, i int primary key, u int unique)
partition by list(g) (partition pa values in (1,2), partition pb values in (3,4));
insert into route_guard_valid values (3,7,40);
replace into route_guard_valid values (4,8,40),(1,8,41);
select row_count();
select * from route_guard_valid order by i;

replace into pruned values (3,1,null,11),(4,1,null,12);
select row_count();
select * from pruned where g=4;
insert into pruned values (1,2,1,9);
replace into pruned values (3,2,cast(null as signed),11),(4,2,cast(null as signed),12);
select row_count();
select * from pruned where g=4 order by i;
insert into pruned values (1,3,1,9);

-- A heap look-up needs the stored g even when ix stores only its encoded key.
create table routed_heap (id int unique,g int,v int,key ix(g,v)) partition by list(g) (partition pa values in (1,2),partition pb values in (3,4));
insert into routed_heap values (7,1,10);
replace into routed_heap values (7,2,20),(7,3,30),(8,4,40);
select row_count();
select * from routed_heap order by id;

-- A matching full UNIQUE key fixes the partition. NULL keys still
-- insert independently and share the batch with actual replacements.
create table keyed_heap (g int,u int,v int,unique(g,u),key ix(v)) partition by list(g) (partition pa values in (1,2),partition pb values in (3,4));
insert into keyed_heap values (1,1,10),(4,2,40);
replace into keyed_heap values (1,1,11),(1,1,12),(1,null,13),(1,null,14),(4,2,42);
select row_count();
select * from keyed_heap where g=1 order by v;
select g,v from keyed_heap force index(ix) where v>0 order by v;

-- CHECK must preserve distinct key and input ordinal slots in the shared sink.
create table checked_keys (i int primary key, u int unique, constraint positive check (i>0));
replace into checked_keys values (1,10),(2,10),(2,20);
select row_count();
replace into checked_keys values (-1,20),(3,20);
select * from checked_keys;

-- Keep the writer's treatment of NULL, even for a prepared statement.
create table ranged (i int primary key,g int) partition by range columns(g) (partition pa values less than (2),partition pb values less than (5));
prepare repl from 'replace into ranged values (1,?),(1,null)';
set @g=7;
execute repl using @g;
alter table ranged add partition (partition pc values less than (9));
execute repl using @g;
select * from ranged;
deallocate prepare repl;

-- Read a stored zero date so that the REPLACE cannot reject it at parse time.
-- The first input matches the old primary key but loses its unique key.
set @saved_mode = @@sql_mode;
set sql_mode = '';
create table temporal_src (seq int primary key, i int, u int, d date);
create table temporal_dst (i int primary key, u int unique, d date);
insert into temporal_dst values (1,99,'2026-01-01');
insert into temporal_src values (1,1,10,'0000-00-00'),(2,2,10,'2026-02-01'),(3,2,20,'2026-03-01');
prepare repl from 'replace into temporal_dst select i,u,d from temporal_src order by seq';
set sql_mode = 'STRICT_TRANS_TABLES,NO_ZERO_DATE';
replace into temporal_dst select i,u,d from temporal_src order by seq;
select * from temporal_dst order by i;
select i from temporal_dst where u=99;
-- A plan prepared in permissive mode must enforce the execution mode too.
execute repl;
select * from temporal_dst order by i;
update temporal_src set d='2026-01-01' where seq=1;
execute repl;
select row_count();
select * from temporal_dst order by i;
deallocate prepare repl;
set sql_mode = @saved_mode;

drop database replace_conflict_lookup_27141;
