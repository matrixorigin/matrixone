-- @case
-- @desc: LEFT JOIN ON with a scalar MAX correlated to its left input
-- @label:bvt
drop database if exists test_left_join_correlated_max;
create database test_left_join_correlated_max;
use test_left_join_correlated_max;

create table jobs (id bigint primary key);
create table job_runs (id bigint primary key, job_id bigint);
insert into jobs values (1), (2), (3);
insert into job_runs values (10, 1), (12, 1), (20, 2);

select j.id, latest.id
from jobs j left join job_runs latest
on latest.id = (select max(r.id) from job_runs r where r.job_id = j.id)
where j.id in (1, 2, 3)
order by j.id;

select j.id, latest.id
from jobs j left join job_runs latest
on (select max(r.id) from job_runs r where j.id = r.job_id) = latest.id and latest.id <> 12
order by j.id;

prepare latest_run from 'select j.id, latest.id from jobs j left join job_runs latest on latest.id = (select max(r.id) from job_runs r where r.job_id = j.id) where j.id in (?)';
set @job_id = 1;
execute latest_run using @job_id;
set @job_id = 3;
execute latest_run using @job_id;
set @job_id = 2;
execute latest_run using @job_id;
set @job_id = 1;
execute latest_run using @job_id;
set @job_id = 4;
execute latest_run using @job_id;

delete from job_runs;
set @job_id = 1;
execute latest_run using @job_id;
deallocate prepare latest_run;

select j.id, latest.id
from jobs j left join job_runs latest
on latest.id = (select max(r.id) from job_runs r where r.job_id = j.id)
order by j.id;

drop database test_left_join_correlated_max;
