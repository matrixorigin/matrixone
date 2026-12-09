-- Prepared distance threshold on an IVFFLAT index: `distfn(v, lit) <op> ?`.
--
-- getDistRangeFromFilters peels a distance predicate off the filter list and pushes it
-- into the index reader, so the whole query collapses to one Vector Index Scan. It used
-- to require a LITERAL bound, so a prepared '?' lost the pushdown and the plan fell back
-- to a base-table scan joined to the index stream -- same answers, much more work.
--
-- The bound may now be an expression that is CONSTANT for the execution (a '?'), which
-- vectorscan constant-folds before the scan. It must still NOT accept a per-row
-- expression such as a column reference: that has no single value to fold and has to
-- stay a residual filter (#25639).
drop database if exists ivf_prep_range;
create database ivf_prep_range;
use ivf_prep_range;
set experimental_ivf_index = 1;
set enable_vector_auto_mode_by_default = 0;

create table t(id int primary key, v vecf32(3));
insert into t values (1,'[1,1,1]'),(2,'[2,2,2]'),(3,'[9,9,9]'),(4,'[10,10,10]');
create index idx using ivfflat on t(v) lists=1 op_type 'vector_l2_ops';
-- distances from [1,1,1]: id1=0, id2=1.73, id3=13.86, id4=15.59

-- Persist entries so storage Top-K scores without loading the embedding.
set @entries = (select distinct i.index_table_name from mo_catalog.mo_indexes i join mo_catalog.mo_tables t on i.table_id=t.rel_id where t.reldatabase=database() and t.relname='t' and i.name='idx' and i.algo_table_type='entries');
-- @ignore:0
select mo_ctl('dn','flush',concat(database(),'.',@entries));
set @stats = concat('select table_cnt, accurate_object_number > 0 as persisted from table_stats("',database(),'.',@entries,'","refresh","full") g');
prepare entry_stats from @stats;
execute entry_stats;
deallocate prepare entry_stats;

-- ============ literal controls ============
select id from t where l2_distance(v,'[1,1,1]') < 5 order by l2_distance(v,'[1,1,1]') limit 2;
select id from t where l2_distance(v,'[1,1,1]') > 5 order by l2_distance(v,'[1,1,1]') limit 2;
select id from t where l2_distance(v,'[1,1,1]') <= 1.7320508 order by l2_distance(v,'[1,1,1]') limit 4;
-- #29381: the widened storage gate includes id2; exact filtering must compact
-- the remaining scalar/distance columns while preserving the empty entry slot.
select id from t where l2_distance(v,'[1,1,1]') <= 1.73205077 order by l2_distance(v,'[1,1,1]') limit 4;

-- #29077: an unrecognized distance-range predicate must not run after a
-- candidate-limited vector scan.  The only matching row is outside the
-- nearest-K prefix, so every indexed mode must agree with the exact control.
select id from t where l2_distance(v,'[1,1,1]') between 13 and 14 order by l2_distance(v,'[1,1,1]') limit 1 by rank with option 'mode=force';
select id from t where l2_distance(v,'[1,1,1]') between 13 and 14 order by l2_distance(v,'[1,1,1]') limit 1 by rank with option 'mode=pre';
select id from t where l2_distance(v,'[1,1,1]') between 13 and 14 order by l2_distance(v,'[1,1,1]') limit 1 by rank with option 'mode=post';
select id from t where l2_distance(v,'[1,1,1]') between 13 and 14 order by l2_distance(v,'[1,1,1]') limit 1 by rank with option 'mode=auto';
prepare between_stmt from 'select id from t where l2_distance(v,''[1,1,1]'') between ? and ? order by l2_distance(v,''[1,1,1]'') limit 1 by rank with option ''mode=pre''';
set @between_lo=13;
set @between_hi=14;
execute between_stmt using @between_lo,@between_hi;
deallocate prepare between_stmt;

-- #29077: a distance predicate whose indexed column is wrapped in CAST must
-- still force exact evaluation after a candidate-limited POST scan.  Twenty
-- rows put id=20 beyond the 11-row overfetch budget for LIMIT 1.
create table wrapped_t(id int primary key, v vecf64(3));
insert into wrapped_t
select result, cast(concat('[', result, ',', result, ',', result, ']') as vecf64(3))
from generate_series(1, 20) g;
create index wrapped_idx using ivfflat on wrapped_t(v) lists=1 op_type 'vector_l2_ops';
set @wrapped_entries = (select distinct i.index_table_name from mo_catalog.mo_indexes i join mo_catalog.mo_tables t on i.table_id=t.rel_id where t.reldatabase=database() and t.relname='wrapped_t' and i.name='wrapped_idx' and i.algo_table_type='entries');
-- @ignore:0
select mo_ctl('dn','flush',concat(database(),'.',@wrapped_entries));
set @wrapped_stats = concat('select table_cnt, accurate_object_number > 0 as persisted from table_stats("',database(),'.',@wrapped_entries,'","refresh","full") g');
prepare wrapped_entry_stats from @wrapped_stats;
execute wrapped_entry_stats;
deallocate prepare wrapped_entry_stats;

select id from wrapped_t where l2_distance(cast(v as vecf32(3)),'[1,1,1]') between 32 and 34 order by l2_distance(v,'[1,1,1]') limit 1 by rank with option 'mode=post';
select id from wrapped_t where l2_distance(v,'[1,1,1]') between 32 and 34 order by l2_distance(v,'[1,1,1]') limit 1 by rank with option 'mode=post';
select id from wrapped_t where l2_distance(cast(v as vecf32(3)),'[1,1,1]') between 32 and 34 order by l2_distance(v,'[1,1,1]') limit 1 by rank with option 'mode=force';
prepare wrapped_between from 'select id from wrapped_t where l2_distance(cast(v as vecf32(3)),''[1,1,1]'') between ? and ? order by l2_distance(v,''[1,1,1]'') limit 1 by rank with option ''mode=post''';
set @wrapped_lo=32;
set @wrapped_hi=34;
execute wrapped_between using @wrapped_lo,@wrapped_hi;
deallocate prepare wrapped_between;

create table u(id int primary key, v vecf32(3), lim double);
insert into u values (1,'[1,1,1]',5),(2,'[2,2,2]',5),(3,'[9,9,9]',0.5),(4,'[10,10,10]',100);
create index uidx using ivfflat on u(v) lists=1 op_type 'vector_l2_ops';

-- #29038: t is warm with L2; u is cold and first searched with squared L2.
-- Each request must use its own units, including when switching back.
select id from t where l2_distance_sq(v,'[1,1,1]') > 100 and l2_distance_sq(v,'[1,1,1]') < 200 order by l2_distance_sq(v,'[1,1,1]') limit 4;
select id from t where l2_distance(v,'[1,1,1]') > 5 and l2_distance(v,'[1,1,1]') < 14 order by l2_distance(v,'[1,1,1]') limit 4;
select id from u where l2_distance_sq(v,'[1,1,1]') > 100 and l2_distance_sq(v,'[1,1,1]') < 200 order by l2_distance_sq(v,'[1,1,1]') limit 4;
select id from u where l2_distance(v,'[1,1,1]') > 5 and l2_distance(v,'[1,1,1]') < 14 order by l2_distance(v,'[1,1,1]') limit 4;

-- ============ the plan, not just the answer ============
-- The pushdown is invisible in the results -- an unpushed bound gives the same rows
-- from a base-table scan joined to the index stream. Assert the SHAPE, or this case
-- passes just as happily with the pushdown gone.
-- @regex("Vector Index Scan",true)
-- @regex("Table Scan",false)
explain select id from t where l2_distance(v,'[1,1,1]') < 5 order by l2_distance(v,'[1,1,1]') limit 2;

-- The same query with a prepared bound must produce the same shape: one index scan,
-- no base-table scan, no join.
prepare plan_stmt from 'explain select id from t where l2_distance(v,''[1,1,1]'') < ? order by l2_distance(v,''[1,1,1]'') limit 2';
set @d=5;
-- @regex("Vector Index Scan",true)
-- @regex("Table Scan",false)
-- @regex("Join",false)
execute plan_stmt using @d;
deallocate prepare plan_stmt;

-- A per-row bound must NOT be pushed: the predicate stays on the scan.
-- @regex("Table Scan",true)
explain select id from u where l2_distance(v,'[1,1,1]') < lim order by id;

-- ============ prepared upper bound ============
prepare lt_stmt from 'select id from t where l2_distance(v,''[1,1,1]'') < ? order by l2_distance(v,''[1,1,1]'') limit 2';
set @d=5;
execute lt_stmt using @d;
-- repeated execution reuses the plan and rebinds the bound
execute lt_stmt using @d;
-- a different bound on the same prepared statement must change the answer
set @d2=1;
execute lt_stmt using @d2;
deallocate prepare lt_stmt;

-- ============ prepared lower bound ============
-- the direction where the filter and the ORDER BY disagree: the nearest rows are the
-- ones the predicate removes, so an unpushed bound would under-return
prepare gt_stmt from 'select id from t where l2_distance(v,''[1,1,1]'') > ? order by l2_distance(v,''[1,1,1]'') limit 2';
set @d=5;
execute gt_stmt using @d;
deallocate prepare gt_stmt;

-- ============ prepared bound on both sides ============
prepare band_stmt from 'select id from t where l2_distance(v,''[1,1,1]'') > ? and l2_distance(v,''[1,1,1]'') < ? order by l2_distance(v,''[1,1,1]'') limit 4';
set @lo=1;
set @hi=14;
execute band_stmt using @lo,@hi;
deallocate prepare band_stmt;

-- ============ a NULL prepared bound selects nothing ============
-- A parameter may legally bind NULL. `distance < NULL` is UNKNOWN for every row, so
-- the answer is the empty set -- and once the predicate is peeled into the range, the
-- range is its only consumer and has to produce that. Erroring instead would turn a
-- valid query into a failure. Both bounds, and reuse in both directions, because the
-- prepared statement must keep working after a NULL binding.
prepare null_upper from 'select id from t where l2_distance(v,''[1,1,1]'') < ? order by l2_distance(v,''[1,1,1]'') limit 2';
set @d=5;
execute null_upper using @d;
set @d=null;
execute null_upper using @d;
set @d=5;
execute null_upper using @d;
deallocate prepare null_upper;

prepare null_lower from 'select id from t where l2_distance(v,''[1,1,1]'') > ? order by l2_distance(v,''[1,1,1]'') limit 2';
set @d=5;
execute null_lower using @d;
set @d=null;
execute null_lower using @d;
set @d=5;
execute null_lower using @d;
deallocate prepare null_lower;

-- Both bounds NULL at once.
prepare null_both from 'select id from t where l2_distance(v,''[1,1,1]'') > ? and l2_distance(v,''[1,1,1]'') < ? order by id';
set @lo=null;
set @hi=null;
execute null_both using @lo,@hi;
deallocate prepare null_both;

-- ============ a per-row bound stays a residual filter ============
-- id is a column, not a constant: it must not be pushed as a range, and the answer must
-- still be right
select id from u where l2_distance(v,'[1,1,1]') < lim order by id;

-- ============ large PRE membership + distance threshold (#27854) ============
-- More than exactPkFilterThreshold source rows force the bounded membership
-- path. The distance range must remain inside storage Top-K instead of making
-- CN read and score every selected entry vector.
create table filtered_t(id int primary key, file_id varchar(20), v vecf32(3), key idx_file_id(file_id));
insert into filtered_t values
    (1,'file1','[1,0,0]'),
    (2,'file1','[2,0,0]'),
    (3,'file1','[3,0,0]');
insert into filtered_t select result + 3, 'file1', '[100,0,0]' from generate_series(1, 101) g;
create index filtered_idx using ivfflat on filtered_t(v) lists=1 op_type 'vector_l2_ops';

select id from filtered_t
where file_id = 'file1' and l2_distance(v,'[0,0,0]') <= 3
order by l2_distance(v,'[0,0,0]') limit 10 by rank with option 'mode=pre';
select id from filtered_t
where file_id = 'file1' and l2_distance(v,'[0,0,0]') <= 3
order by l2_distance(v,'[0,0,0]') limit 10 by rank with option 'mode=force';

set enable_vector_auto_mode_by_default = 1;
drop database ivf_prep_range;
