drop account if exists clone_hnsw_drop_tenant;
drop snapshot if exists clone_hnsw_drop_snapshot;
drop database if exists clone_hnsw_drop_source;

create account clone_hnsw_drop_tenant admin_name = 'admin' identified by '111';
-- @session:id=1&user=clone_hnsw_drop_tenant:admin&password=111
drop database if exists clone_hnsw_drop_target;
-- @session
create database clone_hnsw_drop_source;
use clone_hnsw_drop_source;
set experimental_hnsw_index = 1;
create table vectors (id bigint primary key, embedding vecf32(3));
insert into vectors values (1, '[1,2,3]'), (2, '[3,2,1]');
create index idx using hnsw on vectors(embedding) op_type 'vector_l2_ops';
insert into vectors values (3, '[2,1,3]');
-- Wait for the source job to complete an iteration before cloning on a fresh server.
-- @wait_expect(2, 60)
select count(*) as ready from mo_catalog.mo_iscp_log where account_id = current_account_id() and table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = 'clone_hnsw_drop_source' and relname = 'vectors') and job_name = 'index_idx' and drop_at is null and job_state = 3 and cast(json_extract(job_status, '$.LSN') as unsigned) > 0 and cast(json_extract(job_status, '$.ErrorCode') as unsigned) = 0;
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
