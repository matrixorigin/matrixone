drop account if exists clone_hnsw_drop_tenant;
drop snapshot if exists clone_hnsw_drop_snapshot;
drop database if exists clone_hnsw_drop_source;

create account clone_hnsw_drop_tenant admin_name = 'admin' identified by '111';
create database clone_hnsw_drop_source;
use clone_hnsw_drop_source;
set experimental_hnsw_index = 1;
create table vectors (id bigint primary key, embedding vecf32(3));
insert into vectors values (1, '[1,2,3]'), (2, '[3,2,1]');
create index idx using hnsw on vectors(embedding) op_type 'vector_l2_ops';
create snapshot clone_hnsw_drop_snapshot for account;
create database clone_hnsw_drop_target clone clone_hnsw_drop_source {snapshot = 'clone_hnsw_drop_snapshot'} to account clone_hnsw_drop_tenant;

-- @session:id=1&user=clone_hnsw_drop_tenant:admin&password=111
drop database clone_hnsw_drop_target;
-- @session
-- @session:id=2&user=clone_hnsw_drop_tenant:admin&password=111
select count(*) as remaining from mo_catalog.mo_database where account_id = current_account_id() and datname = 'clone_hnsw_drop_target';
-- @session

drop account clone_hnsw_drop_tenant;
drop snapshot clone_hnsw_drop_snapshot;
drop database clone_hnsw_drop_source;
