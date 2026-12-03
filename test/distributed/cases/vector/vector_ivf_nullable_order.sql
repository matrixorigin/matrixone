drop database if exists ivf_nullable_order;
create database ivf_nullable_order;
use ivf_nullable_order;
set @old_ivf_pre = @@session.enable_vector_prefilter_by_default;
set @old_ivf_auto = @@session.enable_vector_auto_mode_by_default;
set @old_ivf_enabled = @@session.experimental_ivf_index;
set @old_ivf_probe = @@session.probe_limit;
set enable_vector_prefilter_by_default = 0;
set enable_vector_auto_mode_by_default = 0;
set experimental_ivf_index = 1;
create table documents(id bigint primary key, category int, embedding vecf32(2));
insert into documents values (1,7,'[1,0]'),(2,7,null),(3,7,'[3,0]'),(4,9,'[4,0]'),(5,9,'[5,0]');
select id from documents where category = 7 order by l2_distance(embedding, '[0,0]') limit 2;
select id from documents order by l2_distance(embedding, '[0,0]') limit 3;
create index vi using ivfflat on documents(embedding) lists=1 op_type 'vector_l2_ops';
-- Ordinary unfiltered Top-K keeps the index and returns the NULL row first.
-- @regex("Table Function on ivf_search",true)
explain select id from documents order by l2_distance(embedding, '[0,0]') limit 3;
select id from documents order by l2_distance(embedding, '[0,0]') limit 3;
select id from documents order by l2_distance(embedding, '[0,0]') limit 2 offset 1;
start transaction;
insert into documents values (6,9,null);
-- A second sort key cannot be applied after taking an arbitrary subset of tied NULLs.
-- @regex("Sort Key",true)
-- @regex("ivf_search",false)
explain select id from documents order by l2_distance(embedding, '[0,0]'), id desc limit 2;
select id from documents order by l2_distance(embedding, '[0,0]'), id desc limit 2;
-- Do not compare the two tied NULLs: after skipping both, the distances are distinct.
select id from documents order by l2_distance(embedding, '[0,0]') limit 2 offset 2;
rollback;
select id from documents where category = 7 order by l2_distance(embedding, '[0,0]') limit 2;
select id from documents where category = 7 order by l2_distance(embedding, '[0,0]') limit 1 offset 1;
select id from documents where category = 7 and embedding is not null order by l2_distance(embedding, '[0,0]') limit 2;
-- The projected vector can be NULL even when its source column was filtered.
select id, cast(l2_distance(v, '[1,0]') as signed) as dist from (select id, category, embedding * nullif(id, 3) as v from documents where category = 7 and embedding is not null limit 2) as projected order by id;
select id, category from (select id, category, embedding * nullif(id, 3) as v from documents where category = 7 and embedding is not null limit 2) as projected order by l2_distance(v, '[1,0]') limit 1;
-- A cached statement must preserve rows when its query vector is NULL.
prepare ivf_nullable_page from 'select id, cast(d as signed) as dist from (select id, l2_distance(embedding, cast(? as vecf32(2))) as d from documents where category = 7 and embedding is not null order by d limit 2) as page order by id';
set @ivf_nullable_probe = null;
execute ivf_nullable_page using @ivf_nullable_probe;
set @ivf_nullable_probe = '[3,0]';
execute ivf_nullable_page using @ivf_nullable_probe;
set @ivf_nullable_probe = null;
execute ivf_nullable_page using @ivf_nullable_probe;
deallocate prepare ivf_nullable_page;
create table saved_page(id bigint);
start transaction;
insert into saved_page select id from documents where category = 7 order by l2_distance(embedding, '[0,0]') limit 2;
commit;
-- @session:id=1{
select id from ivf_nullable_order.saved_page order by id;
-- @session}
-- A probe of the wrong width was never evaluated against a non-NULL vector.
-- The index must not introduce an eager distance error on either page.
create table no_distance(id int primary key, embedding vecf32(2));
create index vi_no_distance using ivfflat on no_distance(embedding) lists=1 op_type 'vector_l2_ops';
select id from no_distance order by l2_distance(embedding, cast('[1,2,3]' as vecf32(3))) limit 1;
insert into no_distance values (9,null);
select id from no_distance order by l2_distance(embedding, cast('[1,2,3]' as vecf32(3))) limit 1;
-- A single probed list holds only 16 vectors. Approximate ranking is allowed,
-- but ordinary SQL must not return a short page if more rows are available.
set probe_limit = 1;
create table sparse_lists(id int primary key, embedding vecf32(2));
insert into sparse_lists select result, cast(concat('[', if(result <= 16, result, 10000 + result), ',0]') as vecf32(2)) from generate_series(1,32) g;
create index vi_sparse using ivfflat on sparse_lists(embedding) lists=2 op_type 'vector_l2_ops';
-- Materialize the ordered pages; an aggregate directly over a derived query can use a different plan.
create table sparse_page(id int);
insert into sparse_page select id from sparse_lists order by l2_distance(embedding,'[0,0]') limit 20;
select count(*) as page_size, count(distinct id) as unique_ids from sparse_page;
truncate table sparse_page;
insert into sparse_page select id from sparse_lists order by l2_distance(embedding,'[0,0]') limit 8 offset 12;
select count(*) as page_size, count(distinct id) as unique_ids from sparse_page;
-- A quantized score can rank IDs, but it cannot replace the projected SQL
-- distance. These two distinct source distances tie after BF16 rounding.
create table bf16_docs(id int primary key, embedding vecf32(2));
insert into bf16_docs values (1,'[1.001,0]'), (2,'[1.0005,0]');
select id, l2_distance(embedding,'[1,0]') as dist from bf16_docs order by dist limit 2;
create index vi_bf16 using ivfflat on bf16_docs(embedding) lists=1 op_type 'vector_l2_ops' quantization 'bf16';
-- @regex("Table Function on ivf_search",true)
-- @regex("Join Type",false)
explain select id from bf16_docs order by l2_distance(embedding,'[1,0]') limit 1;
-- Neither mandatory IVF output column is exposed by this projection.
-- @regex("Table Function on ivf_search",true)
explain select 1 as present from bf16_docs order by l2_distance(embedding,'[1,0]') limit 2;
select 1 as present from bf16_docs order by l2_distance(embedding,'[1,0]') limit 2;
-- The returned score is exact without forcing a full scan for ranking.
-- @regex("Table Function on ivf_search",true)
explain select id, l2_distance(embedding,'[1,0]') as dist from bf16_docs order by dist limit 2;
select id, l2_distance(embedding,'[1,0]') as dist from bf16_docs order by dist limit 2;
create table saved_bf16_page(id int, dist double, other_dist double);
start transaction;
insert into saved_bf16_page(id, dist)
select id, l2_distance(embedding,'[1,0]') as dist from bf16_docs order by dist limit 2;
commit;
start transaction;
insert into saved_bf16_page
select id, l2_distance(embedding,'[1,0]') as dist, l2_distance(embedding,'[0,0]') as other_dist
from bf16_docs order by dist limit 1 offset 1;
commit;
-- @session:id=1{
select s.id, cast(s.dist = l2_distance(b.embedding,'[1,0]') as signed) as matches_base
from ivf_nullable_order.saved_bf16_page s join ivf_nullable_order.bf16_docs b on s.id = b.id
where s.other_dist is null order by s.id;
select s.id, cast(s.dist = l2_distance(b.embedding,'[1,0]') and s.other_dist = l2_distance(b.embedding,'[0,0]') as signed) as matches_base
from ivf_nullable_order.saved_bf16_page s join ivf_nullable_order.bf16_docs b on s.id = b.id
where s.other_dist is not null;
-- @session}
set probe_limit = @old_ivf_probe;
set enable_vector_auto_mode_by_default = @old_ivf_auto;
set enable_vector_prefilter_by_default = @old_ivf_pre;
set experimental_ivf_index = @old_ivf_enabled;
drop database ivf_nullable_order;
