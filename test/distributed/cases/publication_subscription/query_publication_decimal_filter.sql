drop account if exists decimal_author;
drop account if exists decimal_reader;
create account decimal_author admin_name 'admin' identified by '111';
create account decimal_reader admin_name 'admin' identified by '111';

-- @session:id=1&user=decimal_author:admin&password=111
create database src;
use src;
set div_precision_increment = 4;
create table amounts(id int primary key, c decimal(10,2), d decimal(10,2), cutoff decimal(16,6));
insert into amounts values (1,1,3,0.333333), (2,2,3,0.666667), (3,3,3,1);
create table limits(id int primary key, cutoff decimal(16,6));
insert into limits select id, cutoff from amounts;
select id, c/d as ratio from amounts order by id;
select id from amounts where c/d = cutoff order by id;
select id from amounts where c/d > cutoff order by id;
select id from amounts where c/d < cutoff order by id;
select a.id from amounts a join limits b on a.id = b.id and a.c/a.d = b.cutoff order by a.id;
select a.id from amounts a join limits b on a.id = b.id and a.c/a.d > b.cutoff order by a.id;
select a.id from amounts a join limits b on a.id = b.id and a.c/a.d < b.cutoff order by a.id;

create publication bad_where database src query
    (select id from amounts where c/d = cutoff) account decimal_reader;
create publication bad_on database src query
    (select a.id from amounts a join limits b on a.id = b.id and a.c/a.d = b.cutoff) account decimal_reader;
create publication bad_nested database src query
    (select id from amounts where (c/d + 0) > cutoff) account decimal_reader;

-- 核对普通查询的负商，并在发布注册时拒绝不兼容的整数 DIV。
create table t(id int primary key, n tinyint unsigned, d tinyint);
insert into t values (1,8,-2);
select n div d as q from t;
create publication bad_div_projection database src query
    (select n div d as q from t) account decimal_reader;
create publication bad_div_where database src query
    (select id from t where (n div d + 1) < 0) account decimal_reader;
create publication bad_div_on database src query
    (select t.id from t join limits l on t.id = l.id and (t.n div t.d + 1) < 0) account decimal_reader;

-- 有符号 BIGINT 除以较窄整数时，普通查询经浮点转换会丢失低位。
create table wide_div(n bigint, d tinyint, wide_d bigint);
insert into wide_div values (9007199254740993,1,1);
select n div d as narrow_q, n div wide_d as wide_q from wide_div;
create publication bad_div_wide database src query
    (select n div d as q from wide_div) account decimal_reader;
show publications;

-- 普通 DECIMAL DIV 可能在对齐小数位时溢出，即使最终商可由 BIGINT 表示。
create table decimal_div_scaling(id int primary key, a decimal(65,0), b decimal(65,30),
    same_scale decimal(16,0), narrow_value decimal(20,0), fraction_value decimal(10,2));
insert into decimal_div_scaling values
    (1,100000000000000000000000000000000000000000000000000,10000000000000000000000000000000000,4,8,2);
select a div b as q from decimal_div_scaling;
select b div a as q from decimal_div_scaling;
create publication bad_div_scaled_dividend database src query
    (select a div b as q from decimal_div_scaling) account decimal_reader;
create publication bad_div_scaled_divisor database src query
    (select id from decimal_div_scaling where b div a = 0) account decimal_reader;
create publication bad_div_scaled_join database src query
    (select t.id from decimal_div_scaling t join limits l on t.id = l.id and t.a div t.b > 0) account decimal_reader;
select narrow_value div same_scale as same_scale_q, narrow_value div fraction_value as scaled_dividend_q,
    fraction_value div narrow_value as scaled_divisor_q from decimal_div_scaling;
create publication div_scaling_controls database src query
    (select narrow_value div same_scale as same_scale_q, narrow_value div fraction_value as scaled_dividend_q,
        fraction_value div narrow_value as scaled_divisor_q from decimal_div_scaling) account decimal_reader;

-- 即使小数位相同，多字除数也可能改变普通 DECIMAL DIV 的商。
create table decimal_div_coefficients(a decimal(21,0), b decimal(21,0), x decimal(65,0));
create publication bad_div_normalized_divisor database src query
    (select a div b as q from decimal_div_coefficients) account decimal_reader;
create publication bad_div_doubled_dividend database src query
    (select (x*x) div (x*x) as q from decimal_div_coefficients) account decimal_reader;

-- 普通查询可以返回负商和负数结果。查询发布在注册时拒绝会改变这些结果的表达式。
create table mixed_arithmetic(id int primary key, n decimal(8,2), s tinyint, u tinyint unsigned);
insert into mixed_arithmetic values (1,-7.50,-7,2);
select n div u as q, s+u as total, u*s as product, (u+1)-4 as delta, (u+1)%s as remainder from mixed_arithmetic;
create publication bad_decimal_div database src query
    (select n div u as q from mixed_arithmetic) account decimal_reader;
create publication bad_decimal_div_reverse database src query
    (select id from mixed_arithmetic where u div n = 0) account decimal_reader;
create publication bad_mixed_add database src query
    (select s+u as total from mixed_arithmetic) account decimal_reader;
create publication bad_mixed_multiply database src query
    (select m.id from mixed_arithmetic m join limits l on m.id = l.id and ((m.u*m.s) + 1) < 0) account decimal_reader;
create publication bad_widened_subtraction database src query
    (select (u+1)-4 as delta from mixed_arithmetic) account decimal_reader;
create publication bad_widened_modulo database src query
    (select (u+1)%s as remainder from mixed_arithmetic) account decimal_reader;
select u-(u+1) as delta, ((u+1)%u)%s as remainder from mixed_arithmetic;
create publication bad_nested_subtraction database src query
    (select u-(u+1) as delta from mixed_arithmetic) account decimal_reader;
create publication bad_nested_modulo database src query
    (select ((u+1)%u)%s as remainder from mixed_arithmetic) account decimal_reader;

-- 核对有符号除数、窄整数减法和安全整数字面量。
select n div s as q, s-u as delta, u+(2+1) as incremented, (u+1)*2 as doubled, (u+1)%2 as remainder from mixed_arithmetic;
create publication mixed_ok database src query
    (select n div s as q, s-u as delta, u+(2+1) as incremented, (u+1)*2 as doubled, (u+1)%2 as remainder from mixed_arithmetic) account decimal_reader;

-- 普通查询和查询发布均按 NO_UNSIGNED_SUBTRACTION 计算有符号差值。
create table unsigned_subtraction(id int primary key, a int unsigned, b int unsigned, s int);
insert into unsigned_subtraction values (1,1,2,0), (2,2,1,0);
set @saved_sql_mode = @@sql_mode;
set sql_mode = 'NO_UNSIGNED_SUBTRACTION';
select a-b as delta from unsigned_subtraction where id = 1;
select a-b as delta, s-a as signed_left, a-s as signed_right, (a+1)-4 as nested_delta from unsigned_subtraction order by id;
create publication signed_subtraction_controls database src query
    (select id, a-b as delta, s-a as signed_left, a-s as signed_right, (a+1)-4 as nested_delta from unsigned_subtraction) account decimal_reader;
set sql_mode = @saved_sql_mode;
select a-b as delta from unsigned_subtraction where id = 2;
create publication default_subtraction database src query
    (select a-b as delta from unsigned_subtraction where id = 2) account decimal_reader;

-- 核对普通查询在窄整数边界的结果及溢出，以及查询发布注册时的检查。
create table narrow_arithmetic(id int primary key, u1 tinyint unsigned, u2 tinyint unsigned,
    s1 tinyint, s2 tinyint, h smallint unsigned, n bigint, w bigint unsigned);
insert into narrow_arithmetic values
    (1,127,128,63,64,32767,7,18446744073709551615),
    (2,128,128,64,64,32767,8,18446744073709551615),
    (3,15,17,11,11,32767,9,9223372036854775808),
    (4,16,16,8,16,32767,10,0);
select u1+u2 as unsigned_sum, s1+s2 as signed_sum from narrow_arithmetic where id = 1;
select u1+u2 as unsigned_sum from narrow_arithmetic where id = 2;
select s1+s2 as signed_sum from narrow_arithmetic where id = 2;
select u1*u2 as unsigned_product, s1*s2 as signed_product from narrow_arithmetic where id = 3;
select u1*u2 as unsigned_product from narrow_arithmetic where id = 4;
select s1*s2 as signed_product from narrow_arithmetic where id = 4;
create publication bad_narrow_sum database src query
    (select u1+u2 as total from narrow_arithmetic) account decimal_reader;
create publication bad_narrow_filter database src query
    (select id from narrow_arithmetic where s1+s2 > 0) account decimal_reader;
create publication bad_narrow_product database src query
    (select t.id from narrow_arithmetic t join limits l on t.id = l.id and (t.u1*t.u2)+1 > 0) account decimal_reader;
create publication bad_signed_product database src query
    (select s1*s2 as product from narrow_arithmetic) account decimal_reader;
-- 即使窄整数结果始终可表示，改为 BIGINT 也可能改变外层运算的重载。
create publication bad_narrow_divisor database src query
    (select w div ((h % u1) + u1) as q from narrow_arithmetic) account decimal_reader;

-- 一元负号将无符号 BIGINT 转为 DECIMAL128，其乘积仍可能溢出。
select (-w)*(-w) as squared from narrow_arithmetic where id = 3;
select (-w)*(-w) as squared from narrow_arithmetic where id = 1;
create publication bad_negative_product database src query
    (select (-w)*(-w) as squared from narrow_arithmetic) account decimal_reader;

select id, w+0 as unchanged, n+n as doubled, n*s1 as product, u2-u1 as delta, u1%u2 as remainder,
    -w as negated, (-w)*1 as negative_product from narrow_arithmetic order by id;
create publication narrow_controls database src query
    (select id, w+0 as unchanged, n+n as doubled, n*s1 as product, u2-u1 as delta, u1%u2 as remainder,
        -w as negated, (-w)*1 as negative_product from narrow_arithmetic) account decimal_reader;

-- DECIMAL 表达式的普通重载可能在物理精度边界报溢出，即使冻结绑定能计算结果。
create table decimal_arithmetic(id int primary key, a decimal(20,0), b decimal(20,0),
    p decimal(18,0), d decimal(38,0), e decimal(38,0), s decimal(20,1), v decimal(20,1),
    i bigint, w bigint unsigned, z decimal(40,0));
insert into decimal_arithmetic values
    (1,10000000000000000000,10000000000000000000,900000000000000000,18446744073709551614,0,
        1000000000000000000.0,1000000000000000000.0,9223372036854775807,18446744073709551615,2),
    (2,20000000000000000000,20000000000000000000,900000000000000000,90000000000000000000000000000000000000,-90000000000000000000000000000000000000,
        2000000000000000000.0,2000000000000000000.0,9223372036854775807,18446744073709551615,2);
select a*b as product from decimal_arithmetic where id = 1;
select a*b as product from decimal_arithmetic where id = 2;
select s*v as scaled_product from decimal_arithmetic where id = 2;
select a*i as mixed_product from decimal_arithmetic where id = 2;
select d+d as total from decimal_arithmetic where id = 2;
select d-e as delta from decimal_arithmetic where id = 2;
select (-w*1)*a as product from decimal_arithmetic where id = 2;
select -((-w*1) % d)*a as product from decimal_arithmetic where id = 2;
select (d % (-w*1))*b as product from decimal_arithmetic where id = 1;
create publication bad_decimal_product database src query
    (select a*b as product from decimal_arithmetic where id = 1) account decimal_reader;
create publication bad_scaled_product database src query
    (select t.id from decimal_arithmetic t join limits l on t.id = l.id and t.s*t.v > 0) account decimal_reader;
create publication bad_decimal_bigint_product database src query
    (select a*i as product from decimal_arithmetic) account decimal_reader;
create publication bad_decimal_sum database src query
    (select id from decimal_arithmetic where d+d > 0) account decimal_reader;
create publication bad_decimal_difference database src query
    (select d-e as delta from decimal_arithmetic) account decimal_reader;
create publication bad_nested_decimal_product database src query
    (select (-w*1)*a as product from decimal_arithmetic) account decimal_reader;
create publication bad_decimal_remainder_product database src query
    (select -((-w*1) % d)*a as product from decimal_arithmetic) account decimal_reader;
create publication bad_reverse_remainder_product database src query
    (select (d % (-w*1))*b as product from decimal_arithmetic) account decimal_reader;

select id, p+p as small_sum, p-p as small_delta, a+p as total, a*p as product,
    z*s as wide_product, (-w*1)*z as nested_wide_product from decimal_arithmetic order by id;
create publication decimal_controls database src query
    (select id, p+p as small_sum, p-p as small_delta, a+p as total, a*p as product,
        z*s as wide_product, (-w*1)*z as nested_wide_product from decimal_arithmetic) account decimal_reader;

-- 普通乘法的 DECIMAL64 输入转换会把 BIT 值的最高位当作符号位。
create table decimal_bits(q decimal(8,0), p decimal(18,0), b64 bit(64), b63 bit(63));
insert into decimal_bits values (5,5,18446744073709551615,9223372036854775807);
select q*b64 as product, b64*q as reverse_product, q*(b63+b63) as composed_bits from decimal_bits;
create publication bad_bit_product database src query
    (select q*b64 as product from decimal_bits) account decimal_reader;
create publication bad_reverse_bit_product database src query
    (select b64*q as product from decimal_bits) account decimal_reader;
create publication bad_nested_bit_product database src query
    (select q*(b63+b63) as product from decimal_bits) account decimal_reader;
-- INSERT SELECT 也可将计算结果写入声明较窄的 BIT 列。
create table decimal_bit_sink(q decimal(8,0), b bit(63));
insert into decimal_bit_sink select q, b63+b63 from decimal_bits;
create publication bad_stored_bit_product database src query
    (select q*b as product from decimal_bit_sink) account decimal_reader;
select p*b64 as same_cast, (q*q)*b64 as wide_operand,
    (q*q)*(b63+b63) as wide_composed_bits from decimal_bits;
create publication decimal_bit_controls database src query
    (select p*b64 as same_cast, (q*q)*b64 as wide_operand,
        (q*q)*(b63+b63) as wide_composed_bits from decimal_bits) account decimal_reader;

-- 比较反向混合符号和同宽 BIGINT 的发布方与订阅方结果。
insert into t values (2,2,-7), (3,2,null), (4,null,-7), (5,0,-7), (6,8,2);
select id, d div n as q from t order by id;
create publication reverse_div database src query
    (select id, d div n as q from t) account decimal_reader;
create publication exact_div database src query
    (select n div wide_d as wide_q from wide_div) account decimal_reader;

-- 保存发布方普通 SELECT 算出的商，再比较两租户看到的完整行集。
create table ratios(id int primary key, ratio decimal(18,8), cutoff decimal(16,6));
insert into ratios select id, c/d, cutoff from amounts;
create publication by_where database src query
    (select id from ratios where ratio = cutoff) account decimal_reader;
create publication by_join database src query
    (select a.id from ratios a join limits b on a.id = b.id and a.ratio = b.cutoff) account decimal_reader;
-- @session

-- @session:id=2&user=decimal_reader:admin&password=111
set div_precision_increment = 12;
create database sub_w from decimal_author publication by_where;
create database sub_j from decimal_author publication by_join;
select id from sub_w.by_where order by id;
select id from sub_j.by_join order by id;
create database sub_reverse_div from decimal_author publication reverse_div;
select id, q from sub_reverse_div.reverse_div order by id;
create database sub_exact_div from decimal_author publication exact_div;
select wide_q from sub_exact_div.exact_div;
create database sub_mixed from decimal_author publication mixed_ok;
select q, delta, incremented, doubled, remainder from sub_mixed.mixed_ok;
create database sub_signed_subtraction from decimal_author publication signed_subtraction_controls;
select delta, signed_left, signed_right, nested_delta from sub_signed_subtraction.signed_subtraction_controls order by id;
create database sub_default_subtraction from decimal_author publication default_subtraction;
select delta from sub_default_subtraction.default_subtraction;
create database sub_narrow_controls from decimal_author publication narrow_controls;
select id, unchanged, doubled, product, delta, remainder, negated, negative_product
    from sub_narrow_controls.narrow_controls order by id;
create database sub_decimal_controls from decimal_author publication decimal_controls;
select id, small_sum, small_delta, total, product, wide_product, nested_wide_product
    from sub_decimal_controls.decimal_controls order by id;
create database sub_decimal_bits from decimal_author publication decimal_bit_controls;
select same_cast, wide_operand, wide_composed_bits from sub_decimal_bits.decimal_bit_controls;
create database sub_div_scaling from decimal_author publication div_scaling_controls;
select same_scale_q, scaled_dividend_q, scaled_divisor_q from sub_div_scaling.div_scaling_controls;
drop database sub_div_scaling;
drop database sub_decimal_bits;
drop database sub_decimal_controls;
drop database sub_narrow_controls;
drop database sub_default_subtraction;
drop database sub_signed_subtraction;
drop database sub_mixed;
drop database sub_exact_div;
drop database sub_reverse_div;
drop database sub_w;
drop database sub_j;
-- @session

drop account decimal_reader;
drop account decimal_author;
