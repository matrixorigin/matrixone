drop database if exists ivf_pre_l2_bound;
create database ivf_pre_l2_bound;
use ivf_pre_l2_bound;
create table docs(id bigint primary key, file_id int, v vecf32(2), key idx_file(file_id));
insert into docs select result, 1, cast(concat('[',result,',0]') as vecf32(2)) from generate_series(1,180) g;
insert into docs values (181,1,null),(182,2,'[1,1]'),(183,3,'[0,0]');
create index idx_v using ivfflat on docs(v) lists=1 op_type 'vector_l2_ops' quantization 'float32';
select id from docs as mo_ivf_alias_0 where file_id=1 and l2_distance(v,'[0,0]')<=3 order by l2_distance(v,'[0,0]') limit 5 by rank with option 'mode=pre';
select id from docs where file_id=1 and l2_distance(v,'[0,0]')<3 order by l2_distance(v,'[0,0]') limit 4 offset 1 by rank with option 'mode=pre';
select id from docs where file_id=1 and l2_distance(v,'[0,0]')<=101 order by l2_distance(v,'[0,0]') limit 3 offset 98 by rank with option 'mode=pre';
select id from docs where file_id=2 and l2_distance(v,'[0,0]')<=1.41421355 order by l2_distance(v,'[0,0]') limit 1 by rank with option 'mode=pre';
select id from docs where file_id=2 and l2_distance(v,'[0,0]')<1.4142135 order by l2_distance(v,'[0,0]') limit 1 by rank with option 'mode=pre';
select id from docs where file_id=1 and l2_distance(v,'[0,0]')<=3 order by l2_distance(v,'[10,0]') limit 2 by rank with option 'mode=pre';
select id from docs where file_id=1 order by l2_distance(v,'[180,0]') limit 1 by rank with option 'mode=pre';
prepare inline_pre from "select id, l2_distance(v,cast(? as vecf32(2))) as d from docs where file_id=2 and l2_distance(v,cast(? as vecf32(2))) <= ? order by d limit 1 by rank with option 'mode=pre'";
set @z='[0,0]', @nz='[-0,0]', @radius=1.41421355;
execute inline_pre using @z, @nz, @radius;
deallocate prepare inline_pre;
select id from docs where file_id=1 and if(id=181,true,l2_distance(v,'[0,0]')<=3) order by l2_distance(v,'[0,0]') limit 2 offset 0 by rank with option 'mode=pre';
select id, l2_distance(v,'[0,0]') as d from docs where file_id=1 and if(id=181,true,l2_distance(v,'[0,0]')<=3) order by l2_distance(v,'[0,0]') limit 2 offset 0 by rank with option 'mode=pre';
select id from docs where file_id=1 and if(id=181,true,l2_distance(v,'[0,0]')<=3) order by l2_distance(v,'[0,0]') limit 2 offset 1 by rank with option 'mode=pre';
select id, l2_distance(v,'[0,0]') as d from docs where file_id=1 and if(id=181,true,l2_distance(v,'[0,0]')<=3) order by l2_distance(v,'[0,0]') limit 2 offset 1 by rank with option 'mode=pre';
create index idx_pk_file on docs(id,file_id);
select id from docs where id=1 and l2_distance(v,'[0,0]')<=3 order by l2_distance(v,'[0,0]') limit 5 by rank with option 'mode=pre';
-- Train two separated lists. Among the four file_id=7 rows, id=2 has
-- float32-rounded distance sqrt(2).
create table covered_docs(id bigint primary key, file_id int, v vecf32(256), key idx_file(file_id));
insert into covered_docs
select result, if(result <= 4, 7, result+8),
       cast(concat('[',if(result = 2,'1,1',concat(if(result <= 8,result,100),',0')),
                   repeat(',0',254),']') as vecf32(256))
from generate_series(1,16) g;
create index idx_v using ivfflat on covered_docs(v) lists=2 op_type 'vector_l2_ops' quantization 'float32';
-- The first 99 file_id=42 vectors are near zero. The last two are in the
-- farther list at distances 99 and 100.
insert into covered_docs
select 100+result, 42,
       cast(concat('[',if(result <= 99,result/1024,result-1),repeat(',0',255),']') as vecf32(256))
from generate_series(1,101) g;
select mo_ctl('dn','flush','ivf_pre_l2_bound.covered_docs') like '%"OK"%' as flushed;
set @ivf_pre_l2_file_index = (
    select distinct i.index_table_name from mo_catalog.mo_indexes i
    join mo_catalog.mo_tables t on i.table_id=t.rel_id
    where t.reldatabase='ivf_pre_l2_bound' and t.relname='covered_docs' and i.name='idx_file'
);
select mo_ctl('dn','flush',concat('ivf_pre_l2_bound.',@ivf_pre_l2_file_index)) like '%"OK"%' as flushed;
-- Persist both lists in a single small entries block.
set @ivf_pre_l2_entries = (select i.index_table_name from mo_catalog.mo_indexes i
join mo_catalog.mo_tables t on i.table_id=t.rel_id
where t.reldatabase='ivf_pre_l2_bound' and t.relname='covered_docs' and i.name='idx_v' and i.algo_table_type='entries');
select mo_ctl('dn','flush',concat('ivf_pre_l2_bound.',@ivf_pre_l2_entries)) like '%"OK"%' as flushed;

-- The scalar index supplies a bounded PK hint. The left join preserves
-- every IVF result, including a PK qualified only by the strict semijoin.
-- A limit above one candidate batch forces the exact semi-join even if the
-- entries have already been flushed and can use native Top-N.
-- @regex("Join Type: LEFT",true)
-- @regex("Limit: 2097151",true)
-- @regex("Index Table Scan.*covered_docs[.]idx_file",true)
-- @regex("Join Type: .*SEMI",true)
-- @regex("l2_distance[(]__mo_index_centroid_fk_entry,.* <=",true)
explain analyze select id from covered_docs where file_id=7
and l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) <= 1.4142135381698608
order by l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) limit 8193 by rank with option 'mode=pre';

select id from covered_docs where file_id=7
and l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) <= 1.4142135381698608
order by l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) limit 4 by rank with option 'mode=pre';
select id from covered_docs where file_id=7
and l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) < 1.4142135381698608
order by l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) limit 4 by rank with option 'mode=pre';
select id from covered_docs where file_id=7
and l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) <= 1.4142135381698608
order by l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) limit 4 by rank with option 'mode=force';
select id from covered_docs where file_id=7
and l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) < 1.4142135381698608
order by l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) limit 4 by rank with option 'mode=force';

-- The projected distance uses the same float32 rounding as the SQL bound.
select l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) as d from covered_docs as mo_ivf_alias_0 where file_id=7
and l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) <= 1.4142135381698608
order by d limit 4 by rank with option 'mode=pre', 'nprobe=2';

-- All 101 keys match file_id=42, so PRE searches the requested lists even
-- when the strict distance bound leaves only 100 matches globally. The
-- one-list page after offset 99 is empty. Probing both lists returns id=200.
select sum(if(d < 100,1,0)) as below, sum(if(d <= 100,1,0)) as at_or_below
from (select l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) as d from covered_docs where file_id=42) hits;
-- @regex("Join Type: LEFT",true)
-- @regex("Limit: 2097151",true)
-- @regex("Index Table Scan.*covered_docs[.]idx_file",true)
-- @regex("Table Function on ivf_search",true)
-- @regex("Sort Key: __dist_func__ INTERNAL",true)
explain analyze select l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) as d from covered_docs where file_id=42
and l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) < 100
order by d limit 1 offset 99 by rank with option 'mode=pre', 'nprobe=1';
select id from covered_docs where file_id=42 and l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) < 100
order by l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) limit 1 offset 99 by rank with option 'mode=pre', 'nprobe=1';
select id from covered_docs where file_id=42 and l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) < 100
order by l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) limit 1 offset 99 by rank with option 'mode=force';
select id from covered_docs where file_id=42 and l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) <= 100
order by l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) limit 1 offset 99 by rank with option 'mode=pre', 'nprobe=1';
select id from covered_docs where file_id=42 and l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) <= 100
order by l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) limit 1 offset 99 by rank with option 'mode=pre', 'nprobe=2';
select id from covered_docs where file_id=42 and l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) <= 100
order by l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) limit 1 offset 99 by rank with option 'mode=force';

create table history_docs(id bigint primary key, file_id int, v vecf32(2), key idx_file(file_id));
insert into history_docs values (1,7,'[1,0]'),(2,7,'[9,0]');
create index idx_v using ivfflat on history_docs(v) lists=1 op_type 'vector_l2_ops' quantization 'float32';
drop snapshot if exists ivf_pre_l2_history_snap;
create snapshot ivf_pre_l2_history_snap for database ivf_pre_l2_bound;
update history_docs set v='[0,0]' where id=2;
select id from history_docs {snapshot='ivf_pre_l2_history_snap'} where file_id=7 and l2_distance(v,'[0,0]')<=2 order by l2_distance(v,'[0,0]') limit 1 by rank with option 'mode=pre';
select id from history_docs where file_id=7 and l2_distance(v,'[0,0]')<=2 order by l2_distance(v,'[0,0]') limit 1 by rank with option 'mode=pre';
drop snapshot ivf_pre_l2_history_snap;
-- #36344. An INCLUDE payload is optional in PRE. Qualify PKs through
-- the scalar index and apply the bound at the entries search.
drop index idx_v on covered_docs;
create index idx_v using ivfflat on covered_docs(v) lists=1 op_type 'vector_l2_ops' include(file_id);
-- @regex("Limit: 2097151",true)
-- @regex("Index Table Scan.*covered_docs[.]idx_file",true)
-- @regex("Table Function on ivf_search",true)
explain analyze select id, file_id, l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) as d from covered_docs where file_id=7
and l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) <= 1.41421355
order by d limit 4 by rank with option 'mode=pre';
select id, file_id, l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) as d from covered_docs where file_id=7
and l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) <= 1.41421355
order by d limit 4 by rank with option 'mode=pre';
-- #36519. Reuse the same PRE plan across the SQL F32 boundary.
prepare bounded_pre from "select id, file_id, l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) as d from covered_docs where file_id=7 and l2_distance(v,cast(concat('[-0',repeat(',0',255),']') as vecf32(256))) <= ? order by d limit 4 by rank with option 'mode=pre'";
set @radius=1.41421353;
execute bounded_pre using @radius;
set @radius=1.41421355;
execute bounded_pre using @radius;
set @radius=1.4142135381698608;
execute bounded_pre using @radius;
deallocate prepare bounded_pre;
-- Swapping only the WHERE arguments must preserve the projected score.
prepare bounded_pre from "select id, file_id, l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) as d from covered_docs where file_id=7 and l2_distance(cast(concat('[0',repeat(',0',255),']') as vecf32(256)),v) <= ? order by d limit 4 by rank with option 'mode=pre'";
execute bounded_pre using @radius;
deallocate prepare bounded_pre;
prepare bounded_pre from "select id, file_id, l2_distance(v,cast(concat('[0',repeat(',0',255),']') as vecf32(256))) as d from covered_docs where file_id=7 and l2_distance(cast(concat('[0',repeat(',0',255),']') as vecf32(256)),v) between 0e0 and ? order by d limit 4 by rank with option 'mode=pre'";
execute bounded_pre using @radius;
deallocate prepare bounded_pre;
prepare bounded_pre from "select id, file_id, l2_distance(v,cast(? as vecf32(256))) as d from covered_docs where file_id=7 and l2_distance(cast(? as vecf32(256)),v) between 0e0 and ? order by d limit 4 by rank with option 'mode=pre'";
set @origin=concat('[0',repeat(',0',255),']'), @other=concat('[1',repeat(',0',255),']');
execute bounded_pre using @origin, @origin, @radius;
execute bounded_pre using @origin, @other, @radius;
set @negative_zero=concat('[-0',repeat(',0',255),']');
execute bounded_pre using @origin, @negative_zero, @radius;
deallocate prepare bounded_pre;
drop database ivf_pre_l2_bound;
