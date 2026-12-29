-- @suite
-- @case
-- @desc:Compact YYMMDD text uses the DATE grammar in projection, filters and assignments.
-- @label:bvt

drop database if exists compact_date_cast;
create database compact_date_cast;
use compact_date_cast;
set @saved_sql_mode = @@session.sql_mode;
set session sql_mode = 'STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION';

create table dates (id int primary key, v varchar(24), d date);
insert into dates (id, v) values
    (1, '990101'), (2, '690101'), (3, '700101'), (4, '000229'),
    (5, '010229'), (6, '991301'), (7, null);
select cast(v as date) as parsed, str_to_date(v, '%y%m%d') as reference_date
    from dates where id = 1;
show warnings;
select id, cast(v as date) as parsed from dates order by id;
select id from dates where cast(v as date) = cast('1999-01-01' as date) order by id;
select cast('990101' as date) as literal_date;
prepare compact_date_param from 'select cast(? as date) as param_date';
set @compact_date_value = '990101';
execute compact_date_param using @compact_date_value;
deallocate prepare compact_date_param;
update dates set d = v where id = 1;
select d from dates where id = 1;

-- Six zeros use the same mode policy as the established compact zero date.
select cast(cast('000000' as date) as char) as short_zero,
       cast(cast('00000000' as date) as char) as long_zero;
set session sql_mode = 'STRICT_TRANS_TABLES,NO_ZERO_DATE,NO_ENGINE_SUBSTITUTION';
select cast(cast('000000' as date) as char) as short_zero,
       cast(cast('00000000' as date) as char) as long_zero;

-- Standalone DATETIME uses midnight; TIME and mixed spellings retain their grammar.
select cast('990101' as datetime) as midnight,
       cast('101112' as time) as duration,
       cast('990101 12:34:56' as datetime) as mixed_datetime,
       date_format('990001 12:34:56', '%Y-%m-%d %T') as mixed_incomplete;

-- The split date prefix must be normalized before checking compact width.
select cast(concat('990101', char(9), ' 12:34:56') as datetime) as mixed_tab,
cast(concat('990101', char(10), 'T12:34:56') as datetime) as mixed_lf,
date_format(concat('990001', char(9), ' 12:34:56'), '%Y-%m-%d %T') as partial_tab,
date_format(concat('990001', char(10), 'T12:34:56'), '%Y-%m-%d %T') as partial_lf,
cast(concat(char(9), '990101', char(10)) as datetime) as trimmed_date,
cast(concat('19990101', char(9), ' 12:34:56') as datetime) as full_date,
cast(concat(char(9), '101112', char(10)) as time) as trimmed_time;

set session sql_mode = @saved_sql_mode;
drop database compact_date_cast;
