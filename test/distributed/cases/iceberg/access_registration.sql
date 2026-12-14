drop snapshot if exists dist_iceberg_jobs_snapshot;
drop account if exists dist_iceberg_access;
create account dist_iceberg_access admin_name 'admin' identified by '111';
-- @capture:access_account_id
select account_id from mo_catalog.mo_account where account_name = 'dist_iceberg_access';
-- @capture:access_moadmin_id
select current_user_id();

-- @session:id=1&user=dist_iceberg_access:admin:accountadmin&password=111
create iceberg catalog dist_iceberg_access_cat with ('uri' = 'https://catalog.example.com/rest', 'type' = 'rest');
-- @capture:access_catalog_id
select catalog_id from mo_catalog.mo_iceberg_catalogs where account_id = {{access_account_id}} and name = 'dist_iceberg_access_cat';
-- @capture:access_role_id
select current_role_id();
-- @capture:access_admin_id
select current_user_id();
-- CALL returns allocated account/catalog IDs. The metadata reads check those keys.
-- @ignore:2,3
call iceberg_register_access('dist_iceberg_access_cat', 'external_principal=tenant-admin,endpoint=s3.example.com,region=us-east-1,bucket=mo-iceberg');
select scope_type, account_id = {{access_account_id}} as correct_account, policy_state
from mo_catalog.mo_iceberg_residency_policy where catalog_id = {{access_catalog_id}};
-- @session

-- The system connection uses the account and role IDs captured by the runner.
-- @ignore:2,3
call iceberg_register_access('dist_iceberg_access_cat', 'scope=cluster,account_id={{access_account_id}},role_id={{access_role_id}},user_id=0,external_principal=cluster-admin,endpoint=s3.example.com,region=us-east-1,bucket=mo-iceberg');
-- @session:id=1&user=dist_iceberg_access:admin:accountadmin&password=111
select scope_type, account_id = if(scope_type = 'cluster', 0, {{access_account_id}}) as correct_account,
       allowed_catalog_uri, allowed_endpoint, allowed_region, allowed_bucket, policy_state,
       created_by = if(scope_type = 'cluster', {{access_moadmin_id}}, {{access_admin_id}}) as correct_creator
from mo_catalog.mo_iceberg_residency_policy where catalog_id = {{access_catalog_id}} order by scope_type;
select external_principal, account_id = {{access_account_id}} as correct_account,
       mo_role_id = {{access_role_id}} as correct_role,
       mo_user_id = if(external_principal = 'cluster-admin', 0, {{access_admin_id}}) as correct_user,
       created_by = if(external_principal = 'cluster-admin', {{access_moadmin_id}}, {{access_admin_id}}) as correct_creator
from mo_catalog.mo_iceberg_principal_map where catalog_id = {{access_catalog_id}} order by external_principal;
-- @session

-- A tenant accountadmin cannot manage cluster access, even for its own catalog.
-- @session:id=2&user=dist_iceberg_access:admin:accountadmin&password=111
call iceberg_register_access('dist_iceberg_access_cat', 'scope=cluster,account_id={{access_account_id}},role_id={{access_role_id}},user_id=0,external_principal=cluster-admin,endpoint=s3.example.com,region=us-east-1,bucket=mo-iceberg');
call iceberg_unregister_access('dist_iceberg_access_cat', 'scope=cluster,account_id={{access_account_id}}');
-- @session

-- Check both registrations from the separate tenant connection after the denials.
-- @session:id=1&user=dist_iceberg_access:admin:accountadmin&password=111
select scope_type, account_id = if(scope_type = 'cluster', 0, {{access_account_id}}) as correct_account,
       allowed_catalog_uri, allowed_endpoint, allowed_region, allowed_bucket, policy_state,
       created_by = if(scope_type = 'cluster', {{access_moadmin_id}}, {{access_admin_id}}) as correct_creator, version
from mo_catalog.mo_iceberg_residency_policy where catalog_id = {{access_catalog_id}} order by scope_type;
select external_principal, account_id = {{access_account_id}} as correct_account,
       mo_role_id = {{access_role_id}} as correct_role,
       mo_user_id = if(external_principal = 'cluster-admin', 0, {{access_admin_id}}) as correct_user,
       created_by = if(external_principal = 'cluster-admin', {{access_moadmin_id}}, {{access_admin_id}}) as correct_creator,
       scope_json, version
from mo_catalog.mo_iceberg_principal_map where catalog_id = {{access_catalog_id}} order by external_principal;
-- @session

-- @ignore:2,3
call iceberg_unregister_access('dist_iceberg_access_cat', 'scope=cluster,account_id={{access_account_id}}');
-- @session:id=1&user=dist_iceberg_access:admin:accountadmin&password=111
drop iceberg catalog dist_iceberg_access_cat;
select scope_type, account_id = {{access_account_id}} as correct_account, policy_state
from mo_catalog.mo_iceberg_residency_policy where catalog_id = {{access_catalog_id}};
select external_principal, account_id = {{access_account_id}} as correct_account,
       mo_role_id = {{access_role_id}} as correct_role, mo_user_id = {{access_admin_id}} as correct_user
from mo_catalog.mo_iceberg_principal_map
where catalog_id = {{access_catalog_id}} and external_principal = 'tenant-admin';

-- @ignore:2,3
call iceberg_unregister_access('dist_iceberg_access_cat');
select count(*) as remaining_policies from mo_catalog.mo_iceberg_residency_policy where catalog_id = {{access_catalog_id}};
select count(*) as remaining_principals from mo_catalog.mo_iceberg_principal_map where catalog_id = {{access_catalog_id}};
drop iceberg catalog dist_iceberg_access_cat;
select count(*) as remaining_catalogs from mo_catalog.mo_iceberg_catalogs where name = 'dist_iceberg_access_cat';
-- @session

-- A repeated restore of the current publishing schema must preserve the admission column.
create snapshot dist_iceberg_jobs_snapshot for account dist_iceberg_access;
restore account dist_iceberg_access{snapshot="dist_iceberg_jobs_snapshot"};
restore account dist_iceberg_access{snapshot="dist_iceberg_jobs_snapshot"};
-- @session:id=1&user=dist_iceberg_access:admin:accountadmin&password=111
select count(admission_token) as empty_admissions from mo_catalog.mo_iceberg_publish_jobs;
create iceberg catalog dist_iceberg_access_cat with ('uri' = 'https://catalog.example.com/rest');
drop iceberg catalog dist_iceberg_access_cat;
-- @session
drop snapshot dist_iceberg_jobs_snapshot;

drop account dist_iceberg_access;
select count(*) as remaining_accounts from mo_catalog.mo_account where account_name = 'dist_iceberg_access';
