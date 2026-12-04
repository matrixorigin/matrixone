drop snapshot if exists ivf_nullable_order_snap;
drop database if exists ivf_nullable_order;
create database ivf_nullable_order;
use ivf_nullable_order;
set @old_ivf_pre = @@session.enable_vector_prefilter_by_default;
set @old_ivf_auto = @@session.enable_vector_auto_mode_by_default;
set enable_vector_prefilter_by_default = 0;
set enable_vector_auto_mode_by_default = 0;
create table documents(id bigint primary key, category int, embedding vecf32(2));
insert into documents values (1,7,'[1,0]'),(2,7,null),(3,7,'[3,0]'),(4,9,'[4,0]'),(5,9,'[5,0]');
-- Without an index, SQL sorting puts the NULL distance first.
select id from documents where category = 7 order by l2_distance(embedding, '[0,0]') limit 2;
create index vi using ivfflat on documents(embedding) lists=1 op_type 'vector_l2_ops';

-- An ordinary literal probe uses ANN candidates. NULL consumes no page slot.
select id from documents where category = 7 order by l2_distance(embedding, '[0,0]') limit 2;
select id from documents where category = 7 order by l2_distance(embedding, '[0,0]') limit 1 offset 1;

-- FORCE retains SQL pagination on the same indexed table.
select id from documents where category = 7 order by l2_distance(embedding, '[0,0]') limit 2 by rank with option 'mode=force';
select id from documents where category = 7 order by l2_distance(embedding, '[0,0]') limit 1 offset 1 by rank with option 'mode=force';
select id from documents where category = 7 and embedding is not null order by l2_distance(embedding, '[0,0]') limit 2;

-- The historical scan retains the SQL sort even though the index existed.
create snapshot ivf_nullable_order_snap for database ivf_nullable_order;
select id from documents {snapshot='ivf_nullable_order_snap'} where category = 7 order by l2_distance(embedding, '[0,0]') limit 2;
drop snapshot ivf_nullable_order_snap;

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

-- A page large enough for all SQL rows still writes only two ANN candidates.
create table saved_page(id bigint);
create table saved_force_page(id bigint);
start transaction;
insert into saved_page select id from documents where category = 7 order by l2_distance(embedding, '[0,0]') limit 3;
insert into saved_force_page select id from documents where category = 7 order by l2_distance(embedding, '[0,0]') limit 3 by rank with option 'mode=force';
commit;
-- @session:id=1{
select group_concat(id order by id) as ids, count(*) as row_count from ivf_nullable_order.saved_page;
select group_concat(id order by id) as ids, count(*) as row_count from ivf_nullable_order.saved_force_page;
-- @session}
set enable_vector_auto_mode_by_default = @old_ivf_auto;
set enable_vector_prefilter_by_default = @old_ivf_pre;
drop database ivf_nullable_order;
