drop table if exists row_number_max_t;
create table row_number_max_t (id bigint primary key, k bigint, d bigint);

prepare rn_max from 'select max(rn) as max_rn from (select row_number() over (order by k) rn from row_number_max_t) q';
execute rn_max;
select cast(nullif(count(*),0) as unsigned) as max_rn from row_number_max_t;

insert into row_number_max_t values (1, 3, 1);
execute rn_max;
select cast(nullif(count(*),0) as unsigned) as max_rn from row_number_max_t;

insert into row_number_max_t values (2, 3, 1), (3, null, 2), (4, null, 2), (5, 7, null);
execute rn_max;
select cast(nullif(count(*),0) as unsigned) as max_rn from row_number_max_t;
select max(rn) as max_rn from (select row_number() over (order by k desc) rn from row_number_max_t where d > 0) q;
select cast(nullif(count(*),0) as unsigned) as max_rn from row_number_max_t where d > 0;

prepare rn_max_filtered from 'select max(rn) as max_rn from (select row_number() over (order by k) rn from row_number_max_t where d > ?) q';
set @rn_threshold = 0;
execute rn_max_filtered using @rn_threshold;
set @rn_threshold = 1;
execute rn_max_filtered using @rn_threshold;
set @rn_threshold = 2;
execute rn_max_filtered using @rn_threshold;
deallocate prepare rn_max_filtered;

begin;
delete from row_number_max_t where id = 1;
execute rn_max;
insert into row_number_max_t values (6, null, 1), (7, 3, 2);
execute rn_max;
rollback;
execute rn_max;

set @@session.sql_select_limit = 0;
execute rn_max;
set @@session.sql_select_limit = default;
execute rn_max;
deallocate prepare rn_max;

select max(rn) from (select row_number() over (partition by d order by k) rn from row_number_max_t) q;
select max(rn) from (select rank() over (order by k) rn from row_number_max_t where d = 1) q;
select max(rn) from (select row_number() over (order by k) rn from row_number_max_t) q where rn = 1;
select max(rn) from (select row_number() over (order by k) rn from row_number_max_t limit 1) q;

drop table row_number_max_t;
