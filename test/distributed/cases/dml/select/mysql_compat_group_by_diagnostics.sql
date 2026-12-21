drop database if exists mysql_compat_group_by_diagnostics;
create database mysql_compat_group_by_diagnostics;
use mysql_compat_group_by_diagnostics;

create table grouped (id int primary key, grp int, label varchar(12), amount int);
insert into grouped values (1,1,'alpha',10),(2,1,'beta',20),(3,2,'gamma',30);
set @saved_group_diagnostics_mode = @@session.sql_mode;
set session sql_mode = 'ONLY_FULL_GROUP_BY';

-- The PHP protocol check distinguishes explicit GROUP BY (1055) from a single implicit aggregate group (1140).
select grp,label,sum(amount) from grouped group by grp order by grp;
select grp,sum(amount) from grouped group by grp order by label;
select grp,sum(amount) from grouped group by grp having label='alpha' order by grp;
select sum(amount),label from grouped;
select grp,min(label) as first_label,sum(amount) as total from grouped group by grp order by grp;
select sum(amount) as total from grouped;

set session sql_mode = @saved_group_diagnostics_mode;
drop database mysql_compat_group_by_diagnostics;
