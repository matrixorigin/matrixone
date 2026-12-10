-- INTERVAL aliases in date arithmetic, including lowercase input.
select '2020-01-02' + interval 1 SQL_TSI_DAY as next_day,
       '2020-01-02' + interval 3 SQL_TSI_QUARTER as three_quarters_later,
       '2020-01-02' + interval 1 sql_tsi_hour as next_hour;

-- TIMESTAMPADD must preserve fractional seconds with mixed-case units.
select timestampadd(SQL_TSI_DAY, 1, '2020-01-02') as next_day,
       timestampadd(sQl_TsI_sEcOnD, 1.5, '2020-01-02 00:00:00') as alias_seconds,
       timestampadd(SECOND, 1.5, '2020-01-02 00:00:00') as canonical_seconds;

-- TIMESTAMPDIFF uses the same units for day and whole-week differences.
select timestampdiff(SQL_TSI_DAY, '2020-01-02', '2020-01-05') as days,
       timestampdiff(SQL_TSI_WEEK, '2020-01-02', '2021-07-05') as alias_weeks,
       timestampdiff(WEEK, '2020-01-02', '2021-07-05') as canonical_weeks;

-- Only supported unquoted SQL_TSI units are accepted.
select timestampadd(SQL_TSI_MICROSECOND, 1, '2020-01-02 00:00:00') as unsupported_alias;
select timestampdiff('sql_tsi_day', '2020-01-02', '2020-01-05') as quoted_unit;

-- Use the same interval on stored dates in WHERE and INSERT SELECT.
drop database if exists sql_tsi_units_30566;
create database sql_tsi_units_30566;
use sql_tsi_units_30566;
create table source_dates (d date);
create table target_dates (d date);
insert into source_dates values ('2020-01-02'), ('2020-01-05');
select d from source_dates where d + interval 1 SQL_TSI_DAY = date '2020-01-03';
insert into target_dates select d + interval 1 SQL_TSI_DAY from source_dates;
select d from target_dates order by d;
drop database sql_tsi_units_30566;
