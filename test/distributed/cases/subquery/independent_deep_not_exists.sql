drop database if exists independent_deep_not_exists;
create database independent_deep_not_exists;
use independent_deep_not_exists;

create table acct (id bigint primary key, code varchar(32), tenant_id bigint);
create table assignment (acct_id bigint, tenant_id bigint);
insert into acct values (1,'A',1),(2,'A',0),(3,'B',0),(4,'C',0);
insert into assignment values (2,1),(3,1),(3,1),(4,2);

-- Local accounts survive shadowing and duplicate assignments do not multiply matches.
select count(*) from acct a
where a.tenant_id = 1 or (a.tenant_id = 0 and exists (
    select 1 from assignment b where b.acct_id = a.id and b.tenant_id = 1
    and not exists (select 1 from acct c where c.code = a.code and c.tenant_id = 1)
));

-- Each parameter retains its original predicate when the statement is reused.
prepare lookup_accounts from 'select a.id from acct a
where a.tenant_id = ? or (a.tenant_id = ? and exists (
    select 1 from assignment b where b.acct_id = a.id and b.tenant_id = ?
    and not exists (select 1 from acct c where c.code = a.code and c.tenant_id = ?)
)) order by a.id';
set @local_tenant = 1, @global_tenant = 0, @assignment_tenant = 1, @shadow_tenant = 1;
execute lookup_accounts using @local_tenant, @global_tenant, @assignment_tenant, @shadow_tenant;
set @assignment_tenant = 2;
execute lookup_accounts using @local_tenant, @global_tenant, @assignment_tenant, @shadow_tenant;
set @assignment_tenant = 1, @shadow_tenant = 2;
execute lookup_accounts using @local_tenant, @global_tenant, @assignment_tenant, @shadow_tenant;
set @shadow_tenant = 1;

-- NULL codes do not match, even when a local account has a NULL code.
insert into acct values (5,null,0),(6,null,1),(7,'A',1);
insert into assignment values (5,1);
execute lookup_accounts using @local_tenant, @global_tenant, @assignment_tenant, @shadow_tenant;

-- Duplicate rows from the outer join are retained.
select a.id from acct a left join assignment d on a.id = d.acct_id and d.tenant_id = 1
where a.tenant_id = 1 or (a.tenant_id = 0 and exists (
    select 1 from assignment b where a.id = b.acct_id and b.tenant_id = 1
    and not exists (select 1 from acct c where a.code = c.code and c.tenant_id = 1)
)) order by a.id;

-- The inner query also depends on the assignment row and cannot be split.
select a.id from acct a
where a.tenant_id = 1 or (a.tenant_id = 0 and exists (
    select 1 from assignment b where b.acct_id = a.id and b.tenant_id = 1
    and not exists (select 1 from acct c where c.code = a.code and c.tenant_id = 1 and c.id = b.acct_id)
)) order by a.id;

delete from assignment;
execute lookup_accounts using @local_tenant, @global_tenant, @assignment_tenant, @shadow_tenant;
deallocate prepare lookup_accounts;
drop database independent_deep_not_exists;
