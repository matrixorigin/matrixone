drop database if exists ivf_nullable_order;
create database ivf_nullable_order;
use ivf_nullable_order;
set @old_ivf_pre = @@session.enable_vector_prefilter_by_default;
set @old_ivf_auto = @@session.enable_vector_auto_mode_by_default;
set enable_vector_prefilter_by_default = 0;
set enable_vector_auto_mode_by_default = 0;
create table documents(id bigint primary key, category int, embedding vecf32(2));
insert into documents values (1,7,'[1,0]'),(2,7,null),(3,7,'[3,0]'),(4,9,'[4,0]'),(5,9,'[5,0]');
select id from documents where category = 7 order by l2_distance(embedding, '[0,0]') limit 2;
create index vi using ivfflat on documents(embedding) lists=1 op_type 'vector_l2_ops';
select id from documents where category = 7 order by l2_distance(embedding, '[0,0]') limit 2;
select id from documents where category = 7 order by l2_distance(embedding, '[0,0]') limit 1 offset 1;
select id from documents where category = 7 and embedding is not null order by l2_distance(embedding, '[0,0]') limit 2;
create table saved_page(id bigint);
start transaction;
insert into saved_page select id from documents where category = 7 order by l2_distance(embedding, '[0,0]') limit 2;
commit;
-- @session:id=1{
select id from ivf_nullable_order.saved_page order by id;
-- @session}
set enable_vector_auto_mode_by_default = @old_ivf_auto;
set enable_vector_prefilter_by_default = @old_ivf_pre;
drop database ivf_nullable_order;
