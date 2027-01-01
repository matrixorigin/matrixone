-- @suite
-- @case
-- @desc:Newly bound explicit text-to-DATE casts accept YYYYMMDD and YYMMDD without changing historical temporal conversions.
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
select cast('990101' as date) as literal_date, cast(' 990101 ' as date) as trimmed_literal_date;
prepare compact_date_param from 'select cast(? as date) as param_date';
set @compact_date_value = '990101';
execute compact_date_param using @compact_date_value;
deallocate prepare compact_date_param;
-- Both SHOW forms expose the same standalone definition for a current view.
create view date_view as select id, cast(v as date) as parsed from dates;
show create view date_view;
show create table date_view;
select id, parsed from date_view order by id;
drop view date_view;
-- An explicit CAST is a separate contract from assignment conversion.
update dates set d = cast(v as date) where id = 1;
select d from dates where id = 1;
update dates set d = v where id = 2;
select d from dates where id = 2;

-- Six zeros use the same mode policy as the established compact zero date.
select cast(cast('000000' as date) as char) as short_zero,
       cast(cast('00000000' as date) as char) as long_zero;
set session sql_mode = 'STRICT_TRANS_TABLES,NO_ZERO_DATE,NO_ENGINE_SUBSTITUTION';
select cast(cast('000000' as date) as char) as short_zero,
       cast(cast('00000000' as date) as char) as long_zero;

-- DATETIME, TIMESTAMP and TIME retain their previous input grammars.
select cast('990101' as datetime) as unchanged_datetime,
       cast('101112' as time) as duration,
       cast('990101 12:34:56' as datetime) as mixed_datetime,
       date_format('990001 12:34:56', '%Y-%m-%d %T') as mixed_incomplete;

-- This change must not widen any mixed datetime or incomplete-calendar grammar.
select cast(concat('990101', char(9), ' 12:34:56') as datetime) as mixed_tab,
       cast(concat('990101', char(10), 'T12:34:56') as datetime) as mixed_lf,
       date_format(concat('990001', char(9), ' 12:34:56'), '%Y-%m-%d %T') as partial_tab,
       date_format(concat('990001', char(10), 'T12:34:56'), '%Y-%m-%d %T') as partial_lf,
       cast(concat(char(9), '990101', char(10)) as date) as binary_source,
       cast(concat('19990101', char(9), ' 12:34:56') as datetime) as full_date,
       cast(concat(char(9), '101112', char(10)) as time) as trimmed_time;

select cast(cast(990101 as decimal(6,0)) as datetime);
select cast(cast(990101 as decimal(6,0)) as timestamp);
select cast(cast(990101 as decimal(6,0)) as date);
select cast(cast(990101 as decimal(6,0)) as time);

-- A newly authored default and CHECK keep their current DATE bindings.
create table date_default_replay (id int primary key,
    d date default (cast('990101' as date)),
    plain date default (cast('1999-01-01' as date)));
show create table date_default_replay;
insert into date_default_replay (id) values (1);
insert into date_default_replay values (2, default, default);
select * from date_default_replay order by id;

create table date_check_replay (id int primary key, v varchar(12),
    constraint ck_date_null check (cast(v as date) is null));
show create table date_check_replay;
insert into date_check_replay values (1, null), (2, '010229');
insert into date_check_replay values (3, '990101');
update date_check_replay set v = '1999-01-01' where id = 1;
select * from date_check_replay order by id;

-- The destination type controls the actual source domain inside CAST.
create table date_default_domains (id int primary key,
    compact_value varchar(20) default (cast(990101 as date)),
    ordinary_value varchar(20) default (cast(19990101 as date)),
    temporal_value date default (cast(cast('1999-01-01 00:00:00' as datetime) as date)));
show create table date_default_domains;
insert into date_default_domains (id) values (1);
insert into date_default_domains values (2, default, default, default);
select * from date_default_domains order by id;

-- Standalone default text preserves variables for the writing session.
set @saved_time_zone = @@session.time_zone;
create table date_default_variables (id int primary key,
    v varchar(64) default @@time_zone,
    w varchar(64) default (@@time_zone),
    z varchar(64) default '@@time_zone');
show create table date_default_variables;
set session time_zone = '+08:00';
insert into date_default_variables (id) values (1);
set session time_zone = '+03:00';
insert into date_default_variables values (2, default, default, default);
select * from date_default_variables order by id;
set session time_zone = @saved_time_zone;

-- Folded defaults preserve the destination column type.
create table t_dt_out (id int primary key, d datetime default (cast('990101' as date)));
show create table t_dt_out;
insert into t_dt_out(id) values(1);
insert into t_dt_out values(2, default);
select id,d from t_dt_out order by id;
create table t_int_out (id int primary key, d int default (cast('990101' as date)));
show create table t_int_out;
insert into t_int_out(id) values(1);
insert into t_int_out values(2, default);
select id,d from t_int_out order by id;
create table t_char_out (id int primary key, d char(20) default (cast('990101' as date)));
show create table t_char_out;
insert into t_char_out(id) values(1);
insert into t_char_out values(2, default);
select id,d from t_char_out order by id;

-- A standalone definition cannot carry the creation time zone of a folded TIMESTAMP.
set @saved_time_zone = @@session.time_zone;
set @saved_explicit_timestamp = @@session.explicit_defaults_for_timestamp;
set session explicit_defaults_for_timestamp = on;
set session time_zone = '+08:00';
create table t_ts_out (id int primary key, d timestamp null default (cast('990101' as date)));
show create table t_ts_out;
set session time_zone = '-03:00';
create table t_ts_concat (id int primary key, d timestamp null default (cast(concat('99','0101') as date)));
show create table t_ts_concat;
set session time_zone = '+00:00';
show create table t_ts_out;
insert into t_ts_out(id) values(1);
insert into t_ts_out values(2, default);
select id,d,unix_timestamp(d) from t_ts_out order by id;
insert into t_ts_concat(id) values(1);
insert into t_ts_concat values(2, default);
select id,d,unix_timestamp(d) from t_ts_concat order by id;
set session explicit_defaults_for_timestamp = @saved_explicit_timestamp;
set session time_zone = @saved_time_zone;

-- A CHECK can combine an explicit DATE cast with an implicit DATE comparison.
create table t_check_mix (id int primary key, v varchar(64), w varchar(64),
    constraint ck_mix check (cast(v as date) = w));
show create table t_check_mix;
insert into t_check_mix values (1,'990101','1999-01-01'), (2,null,'1999-01-02');
insert into t_check_mix values (3,'990101','1999-01-02');
update t_check_mix set w='1999-01-02' where id=1;
select id,v,w from t_check_mix order by id;
create table t_check_commuted (id int primary key, v varchar(64), w varchar(64),
    constraint ck_commuted check (w = cast(v as date)));
show create table t_check_commuted;
insert into t_check_commuted values (1,'990101','1999-01-01'), (2,'990101',null);
insert into t_check_commuted values (3,'990101','1999-01-02');
update t_check_commuted set w='1999-01-02' where id=1;
select id,v,w from t_check_commuted order by id;

-- An UNKNOWN predicate binds like the corresponding NULL predicate.
create table t_check_or_unknown (id int primary key, v varchar(64), w varchar(64),
    constraint ck_or_unknown check ((cast(v as date) = w) or (w is unknown)));
show create table t_check_or_unknown;
insert into t_check_or_unknown values (1,'990101','1999-01-01'), (2,null,'1999-01-02'), (3,'990101',null);
insert into t_check_or_unknown values (4,'990101','1999-01-02');
update t_check_or_unknown set w='1999-01-02' where id=1;
select id,v,w from t_check_or_unknown order by id;

create table t_check_or_null (id int primary key, v varchar(64), w varchar(64),
    constraint ck_or_null check ((cast(v as date) = w) or (w is null)));
show create table t_check_or_null;
insert into t_check_or_null values (1,'990101','1999-01-01'), (2,null,'1999-01-02'), (3,'990101',null);
insert into t_check_or_null values (4,'990101','1999-01-02');
update t_check_or_null set w='1999-01-02' where id=1;
select id,v,w from t_check_or_null order by id;

-- AND with a non-NULL guard rejects NULL on the right even when equality is UNKNOWN.
create table t_check_and_not_unknown (id int primary key, v varchar(64), w varchar(64),
    constraint ck_and_not_unknown check ((w = cast(v as date)) and (w is not unknown)));
show create table t_check_and_not_unknown;
insert into t_check_and_not_unknown values (1,'990101','1999-01-01'), (2,null,'1999-01-02');
insert into t_check_and_not_unknown values (3,'990101',null);
insert into t_check_and_not_unknown values (4,'990101','1999-01-02');
update t_check_and_not_unknown set w='1999-01-02' where id=1;
select id,v,w from t_check_and_not_unknown order by id;

create table t_check_and_not_null (id int primary key, v varchar(64), w varchar(64),
    constraint ck_and_not_null check ((w = cast(v as date)) and (w is not null)));
show create table t_check_and_not_null;
insert into t_check_and_not_null values (1,'990101','1999-01-01'), (2,null,'1999-01-02');
insert into t_check_and_not_null values (3,'990101',null);
insert into t_check_and_not_null values (4,'990101','1999-01-02');
update t_check_and_not_null set w='1999-01-02' where id=1;
select id,v,w from t_check_and_not_null order by id;

-- Boolean tests on a nullable flag preserve the mixed DATE comparison.
create table t_check_is_true (id int primary key, v varchar(64), w varchar(64), flag boolean null,
    constraint ck_is_true check ((cast(v as date) = w) or (flag is true)));
show create table t_check_is_true;
insert into t_check_is_true values (1,'990101','1999-01-01',null), (2,'990101',null,null),
    (3,'990101','1999-01-02',true);
insert into t_check_is_true values (4,'990101','1999-01-02',null);
update t_check_is_true set w='1999-01-02' where id=1;
select id,v,w,flag from t_check_is_true order by id;

-- UNKNOWN equality passes AND with a true predicate, but fails with a false one.
create table t_check_is_false (id int primary key, v varchar(64), w varchar(64), flag boolean null,
    constraint ck_is_false check ((w = cast(v as date)) and (flag is false)));
show create table t_check_is_false;
insert into t_check_is_false values (1,'990101','1999-01-01',false), (2,null,'1999-01-02',false);
insert into t_check_is_false values (3,'990101',null,null);
insert into t_check_is_false values (4,'990101','1999-01-02',null);
update t_check_is_false set flag=null where id=1;
select id,v,w,flag from t_check_is_false order by id;

-- A NULL flag satisfies each negated Boolean test even when the dates differ.
create table t_check_is_not_true (id int primary key, v varchar(64), w varchar(64), flag boolean null,
    constraint ck_is_not_true check ((cast(v as date) = w) or (flag is not true)));
show create table t_check_is_not_true;
insert into t_check_is_not_true values (1,'990101','1999-01-02',null), (2,'990101',null,true);
insert into t_check_is_not_true values (3,'990101','1999-01-02',true);
update t_check_is_not_true set flag=true where id=1;
select id,v,w,flag from t_check_is_not_true order by id;

create table t_check_is_not_false (id int primary key, v varchar(64), w varchar(64), flag boolean null,
    constraint ck_is_not_false check ((cast(v as date) = w) or (flag is not false)));
show create table t_check_is_not_false;
insert into t_check_is_not_false values (1,'990101','1999-01-02',null), (2,'990101',null,false);
insert into t_check_is_not_false values (3,'990101','1999-01-02',false);
update t_check_is_not_false set flag=false where id=1;
select id,v,w,flag from t_check_is_not_false order by id;

set session sql_mode = @saved_sql_mode;
drop database compact_date_cast;
