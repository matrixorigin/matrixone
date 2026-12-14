-- @suite

-- @case
-- @desc: MySQL compatibility cases for CAST/CONVERT target type matrix
-- @label:bvt

set session sql_mode = default;
drop database if exists mysql_compat_cast_convert_matrix;
create database mysql_compat_cast_convert_matrix;
use mysql_compat_cast_convert_matrix;
set time_zone = '+00:00';

set session sql_mode = 'STRICT_TRANS_TABLES';
select cast('5x' as unsigned) as unsigned_prefix, cast('-7z' as signed) as signed_prefix;
show warnings;
select case when false then cast('1x' as signed) else cast('  42 ' as signed) end as clean;
show warnings;

create table cast_dst (v bigint);
insert into cast_dst values (9);
insert into cast_dst values (cast('5x' as unsigned));
show warnings;
set session max_error_count = 0;
set session sql_mode = 'STRICT_ALL_TABLES';
update cast_dst set v = cast('5x' as signed);
insert into cast_dst select cast('5x' as signed);
select v from cast_dst;
set session max_error_count = default;
insert ignore into cast_dst values (cast('5x' as signed));
show warnings;
update ignore cast_dst set v = cast('5x' as unsigned) where v = 9;
show warnings;
select approx_percentile(v, cast('1x' as signed)) as p from cast_dst;
show warnings;
set session sql_mode = '';
insert into cast_dst select cast('5x' as unsigned);
show warnings;
select v from cast_dst order by v;
drop table cast_dst;
set session sql_mode = default;

select cast('  -12' as signed) as signed_ws,
       cast('0012' as unsigned) as unsigned_leading_zero,
       cast('12.75' as decimal(6,2)) as decimal_scale,
       cast('12.75' as double) as double_value,
       cast('-12.75' as float) as float_value;

select cast('12.344' as decimal(6,2)) as decimal_round_down,
       cast('12.345' as decimal(6,2)) as decimal_round_up,
       cast('-12.345' as decimal(6,2)) as decimal_negative_round,
       cast('7e0' as double) as double_exp,
       cast('7e0' as float) as float_exp,
       cast('1e-3' as decimal(8,4)) as decimal_exp;

select convert('42', signed) as convert_signed,
       convert('42', unsigned) as convert_unsigned,
       convert('42.50', decimal(6,2)) as convert_decimal;

select convert('AZ', char(2)) as convert_char_explicit,
       length(convert('AZ', char(2))) as convert_char_len,
       convert(12345, char(5)) as convert_int_char,
       length(convert(12345, char(5))) as convert_int_char_len;

select hex(convert('AZ', binary(4))) as convert_binary_fixed_hex,
       length(convert('AZ', binary(4))) as convert_binary_fixed_len;

select cast(12345 as char) as int_to_char,
       cast(-12.50 as char) as decimal_to_char,
       hex(cast('AZ' as binary)) as binary_hex,
       length(cast('AZ' as binary)) as binary_len;

select hex(cast('AZ' as binary(4))) as binary_fixed_hex,
       length(cast('AZ' as binary(4))) as binary_fixed_len;

select cast(_binary X'4142' as char) as binary_literal_to_char,
       hex(cast(_binary X'4142' as binary(4))) as binary_literal_to_fixed_binary;

select cast(b'1010' as unsigned) as bit_literal_unsigned,
       cast(b'1010' as signed) as bit_literal_signed,
       cast(true as signed) as bool_true_signed,
       cast(false as unsigned) as bool_false_unsigned;

select cast('2024-01-02' as date) as cast_date,
       cast('2024-01-02 03:04:05.123456' as datetime(6)) as cast_datetime6,
       cast('03:04:05.123456' as time(6)) as cast_time6;

select cast('20240102' as date) as compact_date,
       cast('20240102030405' as datetime) as compact_datetime,
       cast('030405' as time) as compact_time,
       cast('34:05' as time) as hour_minute_time;

select convert('20240102', date) as convert_compact_date,
       convert('20240102030405', datetime) as convert_compact_datetime,
       convert('030405', time) as convert_compact_time,
       convert('34:05', time) as convert_hour_minute_time;

select cast(cast('2024-01-02' as date) as char) as date_to_char,
       cast(cast('2024-01-02 03:04:05.123456' as datetime(6)) as char) as datetime_to_char,
       cast(cast('03:04:05.123456' as time(6)) as char) as time_to_char;

select json_extract(cast('{"a": 1, "b": "2"}' as json), '$.a') as json_a,
       json_unquote(json_extract(cast('{"a": 1, "b": "2"}' as json), '$.b')) as json_b;

select json_type(cast('[1, "2", null]' as json)) as json_array_type,
       json_extract(cast('[1, "2", null]' as json), '$[1]') as json_array_value,
       json_type(cast('true' as json)) as json_bool_type,
       json_type(cast('null' as json)) as json_null_type;

select cast(null as signed) as null_signed,
       cast(null as unsigned) as null_unsigned,
       cast(null as decimal(6,2)) as null_decimal,
       cast(null as char) as null_char,
       cast(null as date) as null_date,
       cast(null as datetime(6)) as null_datetime,
       cast(null as time(6)) as null_time;

select cast('-0' as signed) as signed_neg_zero,
       cast('  +0' as signed) as signed_plus_zero_ws,
       cast('000.00' as decimal(6,2)) as decimal_zero_padded;

select cast(9223372036854775807 as signed) as signed_max,
       cast(18446744073709551615 as unsigned) as unsigned_max,
       cast('18446744073709551615' as unsigned) as unsigned_string_max;

select cast('0000-00-00' as date) as zero_date,
       cast('00:00:00' as time) as zero_time;

select convert(null, signed) as convert_null_signed,
       convert(null, unsigned) as convert_null_unsigned,
       convert(null, decimal(6,2)) as convert_null_decimal;

drop database mysql_compat_cast_convert_matrix;
