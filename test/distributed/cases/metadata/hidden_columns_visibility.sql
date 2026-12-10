drop account if exists catalog_hidden_visibility_tenant;
drop database if exists catalog_hidden_visibility;
create database catalog_hidden_visibility;
use catalog_hidden_visibility;
create table ordinary (issue_number bigint, amount decimal(20,2));
insert into ordinary values (1, 10.25);
create table from_ctas as select issue_number, amount from ordinary;
create table explicit_key (id int primary key, `__mo_fake_pk_col` bigint unsigned);
select table_name, ordinal_position, column_name from information_schema.columns
where table_schema = 'catalog_hidden_visibility'
  and table_name in ('ordinary', 'from_ctas', 'explicit_key')
order by table_name, ordinal_position;
select * from from_ctas;
create account catalog_hidden_visibility_tenant admin_name 'admin' identified by '111';
-- @session:id=2&user=catalog_hidden_visibility_tenant:admin&password=111
create database catalog_hidden_visibility;
use catalog_hidden_visibility;
create table ordinary (tenant_issue_number bigint, state varchar(16));
select table_name, ordinal_position, column_name from information_schema.columns
where table_schema = 'catalog_hidden_visibility' and table_name = 'ordinary'
order by ordinal_position;
drop database catalog_hidden_visibility;
-- @session
select table_name, ordinal_position, column_name from information_schema.columns
where table_schema = 'catalog_hidden_visibility' and table_name = 'ordinary'
order by ordinal_position;
drop account catalog_hidden_visibility_tenant;
drop database catalog_hidden_visibility;
