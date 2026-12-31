set @old_time_zone = @@session.time_zone;
set time_zone = '+01:00';

drop table if exists null_safe_temporal;
create table null_safe_temporal (id int primary key, s timestamp null, d datetime(6) null);
insert into null_safe_temporal values
    (1, '2024-01-01 12:00:00', '2024-01-01 12:00:00');
insert into null_safe_temporal values
    (2, '2024-01-01 13:00:00', '2024-01-01 12:00:00'),
    (3, null, null),
    (4, '2024-01-01 12:00:00', null),
    (5, null, '2024-01-01 12:00:00'),
    (6, '2024-01-01 12:00:00', '2024-01-01 12:00:00.100000'),
    (7, '2024-01-01 12:00:01', '2024-01-01 12:00:00.900000');

select id, s from null_safe_temporal where s <=> cast('2024-01-01 12:00:00' as datetime) order by id;
select id, s from null_safe_temporal where s = cast('2024-01-01 12:00:00' as datetime) order by id;
select id, s from null_safe_temporal where cast(s as datetime) <=> cast('2024-01-01 12:00:00' as datetime) order by id;
select id, s from null_safe_temporal where cast('2024-01-01 12:00:00' as datetime) <=> s order by id;
select id, s <=> d as timestamp_first, d <=> s as datetime_first from null_safe_temporal order by id;

prepare null_safe_time from 'select id from null_safe_temporal where s <=> cast(? as datetime(6)) order by id';
set @local_time = '2024-01-01 12:00:00.000000';
execute null_safe_time using @local_time;
set @local_time = '2024-01-01 12:00:00.100000';
execute null_safe_time using @local_time;
set @local_time = null;
execute null_safe_time using @local_time;
deallocate prepare null_safe_time;

set time_zone = '+00:00';
select id, s <=> d as timestamp_first, d <=> s as datetime_first from null_safe_temporal order by id;

drop table null_safe_temporal;
set time_zone = @old_time_zone;
