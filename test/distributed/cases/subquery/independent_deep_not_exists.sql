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

-- Quoted tenant IDs must preserve both the assignment and the shadow check.
select a.id from acct a
where a.tenant_id = 1 or (a.tenant_id = 0 and exists (
    select 1 from assignment b where b.acct_id = a.id and b.tenant_id = '1'
    and not exists (select 1 from acct c where c.code = a.code and c.tenant_id = '1')
)) order by a.id;

-- A comparison against an untyped NULL cannot match an assignment.
select a.id from acct a
where a.tenant_id = 1 or (a.tenant_id = 0 and exists (
    select 1 from assignment b where b.acct_id = a.id and b.tenant_id = null
    and not exists (select 1 from acct c where c.code = a.code and c.tenant_id = 1)
)) order by a.id;

-- The last VALUES row cannot establish non-nullability for the whole column.
select a.id from (values row(2,cast(null as signed)), row(3,cast(3 as signed))) a(id,k)
where a.id = 99 or exists (
    select 1 from assignment b where b.acct_id = a.id
    and not exists (select 1 from acct c where c.id = a.k)
) order by a.id;

-- A NOT NULL key on the null-supplying side can still be NULL.
select a.id from acct a left join acct d on d.id = a.id and a.id = 2
where a.tenant_id = 1 or (a.tenant_id = 0 and exists (
    select 1 from assignment b where b.acct_id = a.id and b.tenant_id = 1
    and not exists (select 1 from acct c where c.id = d.id)
)) order by a.id;

select a.id from acct a left join acct d on d.id = a.id and a.id = 2
where a.tenant_id = 1 or (a.tenant_id = 0 and exists (
    select 1 from assignment b where b.acct_id = a.id and b.tenant_id = 1
    and not exists (select 1 from acct c where d.id = c.id and c.code = a.code)
)) order by a.id;

-- The positive existence test also requires a TRUE match on its key.
select a.id from acct a left join acct d on d.id = a.id and a.id = 3
where a.tenant_id = 1 or (a.tenant_id = 0 and exists (
    select 1 from acct b where b.id = d.id and b.tenant_id = 0
    and not exists (select 1 from acct c where c.code = a.code and c.tenant_id = 1)
)) order by a.id;

-- HAVING changes whether the inner query returns a row.
select a.id from acct a
where a.tenant_id = 1 or (a.tenant_id = 0 and exists (
    select 1 from assignment b where b.acct_id = a.id and b.tenant_id = 1
    and not exists (select 1 from acct c where c.code = a.code and c.tenant_id = 1 having false)
)) order by a.id;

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
-- JSON numbers can compare equal with different encodings, while NaN does not equal itself.
create table comparison_outer (id int primary key, j json not null, f double not null);
create table comparison_inner (k int not null, j json not null, f double not null);
insert into comparison_outer values (1,'1.0',cast('NaN' as double));
insert into comparison_inner values (1,'1',cast('NaN' as double));
select a.j = b.j as json_equal, a.f = b.f as double_equal
from comparison_outer a cross join comparison_inner b;

select a.id from comparison_outer a where a.id = 99 or exists (
    select 1 from comparison_inner b where b.k = a.id
    and not exists (select 1 from comparison_inner c where c.j = a.j)
) order by a.id;

select a.id from comparison_outer a where a.id = 99 or exists (
    select 1 from comparison_inner b where b.k = a.id
    and not exists (select 1 from comparison_inner c where c.f = a.f and c.k = a.id)
) order by a.id;

select a.id from comparison_outer a where exists (
    select 1 from comparison_inner b where b.j = a.j
    and not exists (select 1 from comparison_inner c where c.k = a.id and c.k = 2)
) order by a.id;

select a.id from comparison_outer a where exists (
    select 1 from comparison_inner b where b.f = a.f
    and not exists (select 1 from comparison_inner c where c.k = a.id and c.k = 2)
) order by a.id;

-- Both equalities on a projected key must survive an earlier join.
create table repeated_key_outer (id int primary key, alt int not null);
create table repeated_key_inner (k int not null);
insert into repeated_key_outer values (1,2);
insert into repeated_key_inner values (1);

select a.id, d.k from repeated_key_outer a
left join repeated_key_inner d on d.k = a.id and d.k = a.alt
where exists (
    select b.k from repeated_key_inner b where b.k = a.id and b.k = a.alt
    and not exists (select c.k from repeated_key_inner c where c.k = a.alt)
) order by a.id;

select a.id, d.k from repeated_key_outer a
left join repeated_key_inner d on d.k = a.id and d.k = a.alt
where exists (
    select b.k from repeated_key_inner b where b.k = a.id
    and not exists (select c.k from repeated_key_inner c where c.k = a.id and c.k = a.alt)
) order by a.id;

-- An unrelated OR arm can also contain equalities on both outer keys.
select a.id from repeated_key_outer a
where exists (select x.k from repeated_key_inner x where x.k = a.id and x.k = a.alt)
or exists (
    select b.k from repeated_key_inner b where b.k = a.id and b.k = a.alt
    and not exists (select c.k from repeated_key_inner c where c.k = a.alt)
) order by a.id;

drop database independent_deep_not_exists;
