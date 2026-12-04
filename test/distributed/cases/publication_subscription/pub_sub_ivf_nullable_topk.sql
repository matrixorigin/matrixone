drop account if exists ivf_topk_subscriber;
drop account if exists ivf_topk_publisher;
create account ivf_topk_publisher admin_name = 'admin' identified by '111';
create account ivf_topk_subscriber admin_name = 'admin' identified by '111';

-- @session:id=1&user=ivf_topk_publisher:admin&password=111
set experimental_ivf_index = 1;
set enable_vector_prefilter_by_default = 0;
set enable_vector_auto_mode_by_default = 0;
create database ivf_topk_source;
create table ivf_topk_source.docs(id int primary key, embedding vecf32(2));
insert into ivf_topk_source.docs values (1,'[1,0]'), (2,null), (3,'[3,0]');
create index vi using ivfflat on ivf_topk_source.docs(embedding) lists=1 op_type 'vector_l2_ops';
-- The publisher uses ANN on the local table and omits the NULL vector.
select id from ivf_topk_source.docs order by l2_distance(embedding,'[1,0]') limit 2;
create publication ivf_topk_publication database ivf_topk_source table docs account ivf_topk_subscriber;
-- @session

-- @session:id=2&user=ivf_topk_subscriber:admin&password=111
set experimental_ivf_index = 1;
set enable_vector_prefilter_by_default = 0;
set enable_vector_auto_mode_by_default = 0;
create database ivf_topk_subscription from ivf_topk_publisher publication ivf_topk_publication;
-- The subscriber has no local database at the publisher's physical name.
select count(*) as local_publisher_dbs from mo_catalog.mo_database where datname = 'ivf_topk_source';
select id from ivf_topk_subscription.docs order by l2_distance(embedding,'[1,0]') limit 2;
select id from ivf_topk_subscription.docs order by l2_distance(embedding,'[1,0]') limit 2 by rank with option 'mode=force';
drop database ivf_topk_subscription;
-- @session

-- @session:id=1&user=ivf_topk_publisher:admin&password=111
drop publication ivf_topk_publication;
drop database ivf_topk_source;
-- @session

drop account ivf_topk_subscriber;
drop account ivf_topk_publisher;
