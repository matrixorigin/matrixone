-- @suite
-- @case
-- @desc Calendar overflow must yield SQL NULL before formatting or storage.
-- @label:bvt

select date_add('9999-12-31 23:59:59.999999', interval 1 microsecond) is null as upper_bound,
       date_sub('0001-01-01 00:00:00.000000', interval 1 microsecond) is null as lower_bound,
       timestampadd(microsecond, 1, '9999-12-31 23:59:59.999999') is null as ts_upper;

select addtime('9999-12-31 23:59:59.999999', '00:00:00.000001') is null as add_overflow,
       subtime('0001-01-01 00:00:00', '00:00:00.000001') is null as sub_overflow,
       date_add(cast('01:02:03' as time), interval 5124095577 hour) is null as hour_overflow;

drop table if exists temporal_bounds;
create table temporal_bounds (id int, d datetime(6), n bigint);
insert into temporal_bounds values (1,'9999-12-31 23:59:59.999999',1),
                                  (2,'0001-01-01 00:00:00',-1),
                                  (3,'2024-02-29 23:59:59.999999',1),
                                  (4,null,1), (5,'2024-01-01',null);
select id, date_add(d,interval n microsecond) as shifted,
       date_sub(d,interval -n microsecond) as reversed from temporal_bounds order by id;
select date_add(d,interval 4294967296 year) is null as huge_year,
       date_sub(d,interval 51539607552 month) is null as huge_month,
       date_add(d,interval 1 year) as clamped from temporal_bounds where id=3;
drop table temporal_bounds;
