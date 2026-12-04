drop snapshot if exists qpr_cluster_snapshot;
drop publication if exists qpr_cluster_healthy;
drop publication if exists qpr_cluster_stale;
drop publication if exists qpr_cluster_revoked;
drop database if exists qpr_cluster_source;
drop account if exists qpr_cluster_reader;

create account qpr_cluster_reader admin_name 'admin' identified by '111';
create database qpr_cluster_source;
create table qpr_cluster_source.healthy_source (id int primary key);
create table qpr_cluster_source.stale_source (id int primary key);
insert into qpr_cluster_source.healthy_source values (17);
insert into qpr_cluster_source.stale_source values (23);
create publication qpr_cluster_healthy database qpr_cluster_source
    query (select id as exported_id from healthy_source) account qpr_cluster_reader;
create publication qpr_cluster_stale database qpr_cluster_source
    query (select id as exported_id from stale_source) account qpr_cluster_reader;
create publication qpr_cluster_revoked database qpr_cluster_source
    query (select id as exported_id from stale_source) account qpr_cluster_reader;

-- @session:id=1&user=qpr_cluster_reader:admin&password=111
create database qpr_healthy_alias from sys publication qpr_cluster_healthy;
create database qpr_stale_alias from sys publication qpr_cluster_stale;
create database qpr_revoked_alias from sys publication qpr_cluster_revoked;
select exported_id from qpr_stale_alias.qpr_cluster_stale;
-- @session

-- 同一份快照保留健康发布、源表已删除的发布，以及失效且已撤权的发布。
drop table qpr_cluster_source.stale_source;
alter publication qpr_cluster_revoked account drop qpr_cluster_reader;
select pub_name, sub_name, status from mo_catalog.mo_subs
    where pub_account_name = 'sys' and sub_account_name = 'qpr_cluster_reader'
      and pub_name = 'qpr_cluster_revoked';
create snapshot qpr_cluster_snapshot for cluster;

-- 修改源数据并移除订阅，确保恢复后读到的是快照里的行和仍获授权的别名。
update qpr_cluster_source.healthy_source set id = 99;
-- @session:id=1&user=qpr_cluster_reader:admin&password=111
drop database qpr_healthy_alias;
drop database qpr_stale_alias;
drop database qpr_revoked_alias;
-- @session

restore cluster {snapshot='qpr_cluster_snapshot'};

select pub_name, scope_kind, json_extract(query_definition, '$.Unavailable') is not null as unavailable
    from mo_catalog.mo_pubs
    where account_id = 0 and pub_name in ('qpr_cluster_healthy', 'qpr_cluster_stale', 'qpr_cluster_revoked')
    order by pub_name;
select pub_name, sub_name, status from mo_catalog.mo_subs
    where pub_account_name = 'sys' and sub_account_name = 'qpr_cluster_reader'
      and pub_name in ('qpr_cluster_healthy', 'qpr_cluster_stale', 'qpr_cluster_revoked')
    order by pub_name;

-- @session:id=2&user=qpr_cluster_reader:admin&password=111
show databases like 'qpr_healthy_alias';
show databases like 'qpr_stale_alias';
show databases like 'qpr_revoked_alias';
create database qpr_revoked_alias from sys publication qpr_cluster_revoked;
select exported_id from qpr_healthy_alias.qpr_cluster_healthy;
select exported_id from qpr_stale_alias.qpr_cluster_stale;
drop database qpr_stale_alias;
create database qpr_new_stale_alias from sys publication qpr_cluster_stale;
show databases like 'qpr_new_stale_alias';
-- @session

drop snapshot qpr_cluster_snapshot;
drop publication qpr_cluster_healthy;
drop publication qpr_cluster_stale;
drop publication qpr_cluster_revoked;
drop database qpr_cluster_source;
drop account qpr_cluster_reader;
