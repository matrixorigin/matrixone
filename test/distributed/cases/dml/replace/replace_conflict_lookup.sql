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

-- A displaced row still evaluates its HASH input. On failure the old
-- key remains occupied. A successful retry counts all three inputs and
-- their three deletes (one stored victim and two intermediate rows).
create table hash_input (g bigint,i int primary key,u int unique) partition by hash(10 div g) partitions 3;
insert into hash_input values (1,1,99);
prepare repl from 'replace into hash_input values (?,1,10),(1,2,10),(1,2,20)';
set @g=0;
execute repl using @g;
select * from hash_input;
set @g=1;
execute repl using @g;
select row_count();
select * from hash_input;
deallocate prepare repl;

-- The parent must exist when a child is offered, including children
-- absent from the final table. It may be the same row or an earlier row.
-- The redundant UNIQUE also exercises two key slots bound to one column.
create table family (i int primary key,u int unique,p int,unique key same_i(i),foreign key(p) references family(i));
insert into family values (1,99,null);
replace into family values (1,10,666),(2,10,null),(2,20,null);
select * from family;
insert into family values (3,99,null);
replace into family values (1,10,3),(2,10,null),(3,30,null);
-- A UNIQUE collision removed the stored parent before the second input.
replace into family values (2,99,null),(3,30,1),(3,40,null);
select * from family;
replace into family values (3,30,3),(1,10,3),(2,10,null),(2,20,null);
select row_count();
select * from family order by i;

-- The single-key path must check losing rows of ordered SELECT too.
create table tree_nodes (i int primary key,p int,foreign key(p) references tree_nodes(i));
create table tree_src (seq int primary key,i int,p int);
insert into tree_src values (1,1,9),(2,1,null);
replace into tree_nodes select i,p from tree_src order by seq;
select count(*) from tree_nodes;
replace into tree_nodes values (1,null),(2,1),(2,null);
select row_count();
select * from tree_nodes order by i;

-- Deleting 1 clears 2.p and releases UNIQUE(p) before 3 claims it.
create table links (i int primary key,p int unique,foreign key(p) references links(i) on delete set null);
insert into links values (1,null),(2,1);
replace into links values (1,null),(3,1),(3,null);
select row_count();
select * from links order by i;
insert into links values (4,1);
select * from links order by i;

-- One input can match both rows. The PK delete clears the unique
-- reference before its lookup, so the child survives with a NULL key.
delete from links;
insert into links values (1,null),(2,1);
replace into links values (1,1);
select row_count();
select * from links order by i;
select i from links where p=1;

-- The primary key is checked first, even when two keys hit different
-- rows from the same uncommitted batch.
create table relatives (i int primary key,u int unique,p int,foreign key(p) references relatives(i) on delete restrict);
begin;
insert into relatives values (1,10,null),(2,20,1);
replace into relatives values (1,20,null),(3,30,null);
select * from relatives order by i;
-- The child goes first, but its replacement would lose its parent.
-- Both deletes must roll back before the next statement.
replace into relatives values (2,10,1),(3,30,null);
select * from relatives order by i;
replace into relatives values (2,10,null),(3,30,null);
select row_count();
select * from relatives order by i;
rollback;
select count(*) from relatives;

-- Both earlier and later lookups can be secondary indexes. The first
-- delete changes the stored child before the second claims its key.
create table siblings (i int primary key,u int unique,v int unique,p int,foreign key(p) references siblings(i) on delete set null);
begin;
insert into siblings values (1,10,100,null),(2,20,200,1);
replace into siblings values (3,10,200,null);
select row_count();
select * from siblings order by i;
rollback;

-- A valid intermediate child must not block a later repair of old data.
set foreign_key_checks=0;
insert into relatives values (1,10,100);
set foreign_key_checks=1;
replace into relatives values (2,11,2),(100,9,null);
select * from relatives order by i;

-- The parent is replaced after a child was inserted by this same SELECT.
create table branch (i int primary key,u int unique,p int,foreign key(p) references branch(i) on delete cascade);
create table offers (seq int primary key,i int,u int,p int);
insert into offers values (1,1,10,null),(2,2,20,1),(3,1,30,null);
replace into branch select i,u,p from offers order by seq;
select row_count();
select * from branch order by i;
insert into branch values (2,20,1);
-- Cascading away 2 makes the next child invalid. Roll back the whole REPLACE.
replace into branch values (1,10,null),(3,40,2),(3,50,null);
select * from branch order by i;

-- The child removed by the PK cascade no longer owns its unique key.
replace into branch values (1,20,null),(3,30,null);
select row_count();
select * from branch order by i;

-- All keys increase, but the child cannot see a future parent.
delete from branch;
replace into branch values (2,50,3),(3,60,null);
select count(*) from branch;
-- The UNIQUE collision with a parent written in this transaction cascades to 2.
begin;
insert into branch values (1,60,null);
replace into branch values (2,50,1),(3,60,null);
select row_count();
select * from branch order by i;
rollback;
-- A conflict-free chain can be checked together.
replace into branch values (1,10,null),(2,20,1),(3,30,2);
select row_count();
select * from branch order by i;

-- The last row does not cover a displaced child's different or missing reference.
replace into branch values (5,60,4),(5,50,1);
replace into branch values (5,60,4),(5,50,null);
-- With an unchanged parent, both replacements must still count.
replace into branch values (5,60,1),(5,50,1);
select row_count();
select * from branch order by i;

-- The first input deletes 5 and loses its UNIQUE key to 6. A missing
-- parent must roll back that delete before the prepared statement is reused.
prepare repl from 'replace into branch values (5,60,?),(6,60,1)';
begin;
set @p=4;
execute repl using @p;
select * from branch where i>=5 order by i;
set @p=2;
execute repl using @p;
select row_count();
select * from branch where i>=5 order by i;
rollback;
deallocate prepare repl;

create table guarded (i int primary key,p int,foreign key(p) references guarded(i) on delete restrict);
begin;
insert into guarded values (9,null);
replace into guarded values (1,null),(2,1),(1,null);
select * from guarded order by i;
commit;
set foreign_key_checks=0;
replace into guarded values (1,null),(2,1),(1,null);
set foreign_key_checks=1;
select * from guarded order by i;
-- Both inputs have NULL child keys, but the stored child still blocks 1.
replace into guarded values (1,null),(2,null);
select * from guarded order by i;
-- Processing the child first makes the same parent replacement legal.
replace into guarded values (2,null),(1,null);
select row_count();
select * from guarded order by i;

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

-- Primary-key identity distinguishes signed zeros, including existing rows.
create table zeros (k double primary key, u int unique);
replace into zeros values (bit_cast(unhex('0000000000000080') as double),10),(0.0,20);
select row_count();
select hex(serial(k)),u from zeros order by u;
replace into zeros values (0.0,30),(bit_cast(unhex('0000000000000080') as double),40);
select row_count();
select hex(serial(k)),u from zeros order by u;
replace into zeros values (0.0,50),(0.0,60);
select row_count();
select hex(serial(k)),u from zeros order by u;

-- A displaced input still deletes the NaN row found through its unique key.
create table payloads (k float primary key, u int unique);
insert into payloads values (bit_cast(unhex('0000c07f') as float),10),(bit_cast(unhex('0100c07f') as float),11);
replace into payloads values (1,10),(1,20);
select row_count();
select hex(serial(k)),u from payloads order by u;
insert into payloads values (2,10);
replace into payloads values (bit_cast(unhex('0100c07f') as float),30),(bit_cast(unhex('0100c07f') as float),31);
select row_count();
select hex(serial(k)),u from payloads order by u;

-- A NaN in a scalar UNIQUE index makes no claim. Deleting its owner
-- through the primary key must also delete that physical index entry.
create table scalar_nan (i int primary key, u double, unique key ux(u));
insert into scalar_nan values (1,bit_cast(unhex('000000000000f87f') as double)),(9,99);
replace into scalar_nan values (1,10),(2,10),(2,20);
set @idx = (select index_table_name from mo_catalog.mo_indexes where name='ux' and table_id=(select rel_id from mo_catalog.mo_tables where reldatabase=database() and relname='scalar_nan') limit 1);
set @probe = concat('select __mo_index_pri_col from `', @idx, '` order by 1');
prepare check_owners from @probe;
execute check_owners;
deallocate prepare check_owners;

-- Every offered self-reference is checked before a later input can hide it.
-- TIME literal coercion must preserve the child precision.
create table time_refs (i int primary key,u time(0) unique,p time(6),foreign key(p) references time_refs(u));
insert into time_refs values (1,'12:12:01.000001',null);
replace into time_refs values (2,null,'12:12:01.000001'),(2,null,null);
select * from time_refs order by i;
select u='12:12:01.000001',u=cast('12:12:01.000001' as time(6)) from time_refs where i=1;

-- Final self-reference checks and ordered input checks use SQL equality for NaN.
create table nan_refs (i double primary key,p double,foreign key(p) references nan_refs(i));
insert into nan_refs values (bit_cast(unhex('000000000000f87f') as double),null);
replace into nan_refs values (2,bit_cast(unhex('000000000000f87f') as double)),(2,null);
select count(*) from nan_refs;
replace into nan_refs values (3,null),(2,bit_cast(unhex('000000000000f87f') as double));
select count(*) from nan_refs;

-- Pruning a NULL unique key cannot change FK equality or rollback.
create table fk_forms (i double primary key,u int unique,p double,foreign key(p) references fk_forms(i));
insert into fk_forms values (bit_cast(unhex('000000000000f87f') as double),17,null),(2,19,null);
replace into fk_forms values (2,null,bit_cast(unhex('000000000000f87f') as double));
replace into fk_forms values (2,cast(null as signed),bit_cast(unhex('000000000000f87f') as double));
replace into fk_forms(i,p) select 2,i from fk_forms where u=17;
prepare repl from 'replace into fk_forms values (2,?,bit_cast(unhex(''000000000000f87f'') as double))';
set @u = null;
execute repl using @u;
deallocate prepare repl;
select count(*) from fk_forms where i=2 and u=19 and p is null;
replace into fk_forms values (2,null,2);
select row_count();

-- Restore a missing parent. Only the second REPLACE has a victim.
create table restrict_fk (i int primary key,u int unique,p int,foreign key(p) references restrict_fk(i) on delete restrict);
set foreign_key_checks=0;
insert into restrict_fk values (1,19,3);
set foreign_key_checks=1;
replace into restrict_fk values (3,null,null);
select row_count();
select count(*) from restrict_fk where i=1 and p=3;
replace into restrict_fk values (3,null,null);
select count(*) from restrict_fk where i=1;

create table cascade_fk (i int primary key,u int unique,p int,foreign key(p) references cascade_fk(i) on delete cascade);
set foreign_key_checks=0;
insert into cascade_fk values (1,19,3);
set foreign_key_checks=1;
replace into cascade_fk values (3,null,null);
select row_count();
select count(*) from cascade_fk where i=1 and p=3;
replace into cascade_fk values (3,null,null);
select row_count();
select count(*) from cascade_fk where i=1;

create table null_fk (i int primary key,u int unique,p int,foreign key(p) references null_fk(i) on delete set null);
set foreign_key_checks=0;
insert into null_fk values (1,19,3);
set foreign_key_checks=1;
replace into null_fk values (3,null,null);
select row_count();
select count(*) from null_fk where i=1 and p=3;
replace into null_fk values (3,null,null);
select row_count();
select count(*) from null_fk where i=1 and p is null;

-- A parent supplied and displaced in the same batch also has children.
set foreign_key_checks=0;
insert into cascade_fk values (2,20,5);
set foreign_key_checks=1;
replace into cascade_fk values (5,50,null),(6,50,null);
select row_count();
select count(*) from cascade_fk where i=2;

-- A cascade can remove the only child blocking the next parent delete.
create table fk_root (i int primary key,u int unique);
create table fk_leaf (id int primary key,a int,b int,foreign key(a) references fk_root(i) on delete cascade,foreign key(b) references fk_root(i) on delete restrict);
insert into fk_root values (1,10),(2,20);
insert into fk_leaf values (100,1,2);
replace into fk_root values (2,40),(1,30);
select count(*) from fk_leaf;
replace into fk_root values (1,30),(2,40);
select row_count();
select count(*) from fk_leaf;
set foreign_key_checks=0;
insert into fk_leaf values (101,5,2);
set foreign_key_checks=1;
replace into fk_root values (5,50),(6,50);
select row_count();
select count(*) from fk_leaf;

-- An arbitrary sibling order can be written together. On reimport only
-- the parent counts as a direct deletion. All old children cascade.
create table cascade_batch (i int primary key,u int unique,p int,foreign key(p) references cascade_batch(i) on delete cascade);
replace into cascade_batch select result,result+20,if(result=2,null,2) from generate_series(2,257,1) g order by result;
select row_count();
replace into cascade_batch select result,result+20,if(result=2,null,2) from generate_series(2,257,1) g order by if(result=2,0,300-result);
select row_count();
select count(*) from cascade_batch where i between 3 and 257 and p=2 and u=i+20;
truncate table cascade_batch;

-- The PK deletes the parent before the UNIQUE key reaches the child.
-- Cascaded descendants release their own keys without another count.
replace into cascade_batch values (1,10,null),(2,20,1),(3,30,2),(1,20,null);
select row_count();
insert into cascade_batch values (2,10,1),(3,30,2);
start transaction;
replace into cascade_batch values (1,10,null),(2,20,1),(3,30,2);
select row_count();
rollback;
select count(*) from cascade_batch where (i=1 and u=20) or (i=2 and u=10 and p=1) or (i=3 and u=30 and p=2);
truncate table cascade_batch;

-- Even a displaced row has to supply a valid reference.
replace into cascade_batch values (1,10,null),(2,20,1),(3,30,88),(1,20,null),(3,40,null);
select count(*) from cascade_batch;

drop database replace_conflict_lookup_27141;
