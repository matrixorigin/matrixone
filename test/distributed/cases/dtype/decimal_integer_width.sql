-- Issue #34559: integer sources assigned to DECIMAL(p,s) obey the declared
-- precision (-10^(p-s) < value < 10^(p-s)) exactly like string and decimal
-- sources, on every write path. Failed writes and COPY ALTERs are atomic.
drop database if exists decimal_int_width_34559;
create database decimal_int_width_34559;
use decimal_int_width_34559;
set @old_sql_mode = @@sql_mode;
set session sql_mode = 'STRICT_TRANS_TABLES';

-- ============================================================
-- (1) INSERT VALUES into DECIMAL(1,0): one -9..9 domain for every source
-- ============================================================
create table direct_decimal (i decimal(1,0));
insert into direct_decimal values (1101);
insert into direct_decimal values ('1102');
insert into direct_decimal values (1103.0);
insert into direct_decimal values (-1101);
insert into direct_decimal values (10);
insert into direct_decimal values (-10);
insert into direct_decimal values ('-10');
insert into direct_decimal values (0x44D);
insert into direct_decimal values (18446744073709551615);
-- a failed multi-row INSERT adds no row
insert into direct_decimal values (1), (1101);
insert into direct_decimal values (-9), (0), (9);
select i from direct_decimal order by i;

-- ============================================================
-- (2) COPY ALTER narrowing INT -> DECIMAL(1,0)
-- ============================================================
create table d (id int primary key, k int);
insert into d values (1, 1101), (2, -9);
alter table d modify column k decimal(1,0), algorithm=copy;
show create table d;
select id, k from d order by id;
create table d_negative (id int primary key, k int);
insert into d_negative values (1, 9), (2, -1102);
alter table d_negative modify column k decimal(1,0), algorithm=copy;
show create table d_negative;
select id, k from d_negative order by id;
-- in-range rows still convert
create table d_ok (id int primary key, k int);
insert into d_ok values (1, 9), (2, -9), (3, null);
alter table d_ok modify column k decimal(1,0), algorithm=copy;
show create table d_ok;
select id, k from d_ok order by id;

-- ============================================================
-- (3) INSERT ... SELECT, UPDATE and prepared INSERT
-- ============================================================
create table src (id int primary key, v bigint, u bigint unsigned);
insert into src values (1, 1101, 18446744073709551615), (2, 5, 7);
create table t1 (id int primary key, x decimal(1,0));
insert into t1 select id, v from src where id = 1;
insert into t1 select id, u from src where id = 1;
insert into t1 select id, v from src where id = 2;
update t1 set x = 1101 where id = 2;
update t1 set x = (select v from src where id = 1) where id = 2;
select id, x from t1 order by id;
update t1 set x = -9 where id = 2;
prepare p1 from 'insert into t1 values (?, ?)';
set @id = 3, @val = 1101;
execute p1 using @id, @val;
set @val = 8;
execute p1 using @id, @val;
deallocate prepare p1;
select id, x from t1 order by id;

-- ============================================================
-- (4) DECIMAL(18,2), DECIMAL(18,0), DECIMAL(38,2) and unsigned sources
-- ============================================================
create table w (id int primary key, a decimal(18,2), c decimal(18,0), b decimal(38,2));
insert into w values (1, 9999999999999999, 999999999999999999, 18446744073709551615);
insert into w values (2, 10000000000000000, 0, 0);
insert into w values (3, -10000000000000000, 0, 0);
insert into w values (4, 0, 9223372036854775807, 0);
insert into w values (5, -9999999999999999, -999999999999999999, -9223372036854775808);
insert into w values (6, 0, -1000000000000000000, 0);
insert into w (id, c) select 7, u from src where id = 1;
insert into w (id, b) select 8, u from src where id = 1;
insert into w (id, a) select 9, u from src where id = 2;
select id, a, c, b from w order by id;

-- ============================================================
-- (5) non-strict mode and INSERT IGNORE keep the string-source contract
-- ============================================================
set session sql_mode = '';
insert into direct_decimal values (1101);
insert into direct_decimal values ('1102');
insert into direct_decimal values (5);
set session sql_mode = 'STRICT_TRANS_TABLES';
insert ignore into direct_decimal values (1101);
insert ignore into direct_decimal values ('1102');
select i from direct_decimal order by i;

-- ============================================================
-- (6) non-assignment contexts do not raise the assignment range error
-- ============================================================
create table q (id int primary key, dec1 decimal(1,0), bi bigint, bu bigint unsigned, tm time);
insert into q values (1, 5, 9223372036854775807, 18446744073709551615, '12:34:56'), (2, -9, -1000000000000000000, 1000000000000000000, '-838:59:59');
select id from q where dec1 = 1101;
select id from q where dec1 in (1101, 5) order by id;
select id from q where dec1 between -1101 and 1101 order by id;
select id, bi > tm, bu < tm, tm between bi and bi from q order by id;
select id, bi + tm, bi - tm, bi / tm, bi div tm from q order by id;
select cast(1101 as decimal(1,0)), cast(-1102 as decimal(1,0));

-- ============================================================
-- (7) GREATEST/LEAST size their DECIMAL target for BIT's whole domain
-- ============================================================
create table gl (id int primary key, b bit(8), d decimal(4,2), b64 bit(64), d18 decimal(18,2));
insert into gl values (1, 100, 12.34, 18446744073709551615, 12.34), (2, 99, 12.34, 1, 12.34);
select id, greatest(b, d), least(b, d), greatest(d, b), least(d, b) from gl order by id;
select id, greatest(b64, d18), least(b64, d18) from gl order by id;

-- ============================================================
-- (8) CHECK and generated columns: operator coercions hold the BIGINT
--     domain, declared column widths still reject
-- ============================================================
create table gen_ok (id int primary key, i bigint, tm time(0),
    s decimal(38,0) generated always as (i + tm) stored,
    v bool generated always as (i > tm) virtual,
    constraint ck_gen_ok check (i > tm));
insert into gen_ok (id, i, tm) values (1, 1000000000000000000, '00:00:01'), (2, 9223372036854775806, '00:00:01');
select id, i, s, v from gen_ok order by id;
create table gen_narrow (id int primary key, i bigint, tm time(0),
    g decimal(1,0) generated always as (i + tm) stored);
insert into gen_narrow (id, i, tm) values (1, 1000000000000000000, '00:00:01');
insert into gen_narrow (id, i, tm) values (2, 9, '00:00:01');
insert into gen_narrow (id, i, tm) values (3, 8, '00:00:01');
select id, i, g from gen_narrow order by id;
create table explicit_ck (id int primary key, i bigint,
    constraint ck_explicit check (cast(i as decimal(18,0)) = i));
insert into explicit_ck values (1, 1000000000000000000);
insert into explicit_ck values (2, 999999999999999999);
select id, i from explicit_ck order by id;

-- ============================================================
-- (9) a representable negative DECIMAL(20,10) keeps the false tuple outcome
--     that operator/row_constructor.sql lost with its 11-digit -93298439024
-- ============================================================
create table neg_tuple (col1 int unsigned, col2 bigint, col3 decimal(20,10));
insert into neg_tuple values (2, 37394, -93298439024);
insert into neg_tuple values (1, 39438432094940434, 838209302.34094043234), (2, 37394, -9329843902.4), (3, null, null);
select col1, col3, (col1, col2, col3 / 45) <= (col1, col2, col3) from neg_tuple order by col1;

-- ============================================================
-- (10) BIT(n) contributes the digits of its declared width: BIT(8) with
--      DECIMAL(65,60) stays an exact DECIMAL(65,60) instead of DOUBLE
-- ============================================================
create table scale_60 (id int primary key, b bit(8), d decimal(65,60));
insert into scale_60 values (1, 100, '0.123456789012345678901234567890123456789012345678901234567891'), (2, 255, '-0.5');
select id, greatest(b, d), least(b, d), greatest(d, b), least(d, b) from scale_60 order by id;
create table bit_widths (id int primary key, b1 bit(1), b3 bit(3), b4 bit(4), b63 bit(63), d decimal(4,2));
insert into bit_widths values (1, 1, 7, 15, 9223372036854775807, 12.34), (2, 0, 0, 0, 0, -12.34);
select id, greatest(b1, d), least(b3, d), greatest(b4, d), greatest(b63, d), least(b63, d) from bit_widths order by id;

-- ============================================================
-- (11) a constant DECIMAL default must fit its column; in-range defaults
--      apply on INSERT, explicit DEFAULT and UPDATE ... SET col = DEFAULT
-- ============================================================
create table def_narrow (id int primary key, d decimal(1,0) default 10);
create table def_ok (id int primary key, d decimal(1,0) default 9, w decimal(38,0) default 1000000000000000001);
insert into def_ok (id) values (1);
insert into def_ok values (2, default, default);
insert into def_ok values (3, -9, 5);
update def_ok set d = default, w = default where id = 3;
select id, d, w from def_ok order by id;

-- ============================================================
-- (12) defaults at the precision boundary: DECIMAL(38,38) and DECIMAL(18,18)
--      +-.999... apply on omitted INSERT, DEFAULT, SET = DEFAULT and ODKU
-- ============================================================
create table def_frac38 (id int primary key,
    p decimal(38,38) default .99999999999999999999999999999999999999,
    n decimal(38,38) default -.99999999999999999999999999999999999999);
insert into def_frac38 (id) values (1);
insert into def_frac38 values (2, default, default);
insert into def_frac38 values (3, 0.5, -0.5), (4, 0.25, -0.25);
update def_frac38 set p = default, n = default where id = 3;
insert into def_frac38 values (4, 0.5, -0.5) on duplicate key update p = default, n = default;
select id, p, n from def_frac38 order by id;
create table def_frac18 (id int primary key,
    p decimal(18,18) default .999999999999999999,
    n decimal(18,18) default -.999999999999999999);
insert into def_frac18 (id) values (1);
insert into def_frac18 values (2, default, default);
insert into def_frac18 values (3, 0.5, -0.5), (4, 0.25, -0.25);
update def_frac18 set p = default, n = default where id = 3;
insert into def_frac18 values (4, 0.5, -0.5) on duplicate key update p = default, n = default;
select id, p, n from def_frac18 order by id;
create table def_frac_over (id int primary key, d decimal(38,38) default 1);
create table def_frac18_over (id int primary key, d decimal(18,18) default -1);

-- ============================================================
-- (13) BIT(64) with DECIMAL(65,60) compares as DECIMAL(76,60): exact for
--      BIT values below 10^16, an error instead of DOUBLE rounding above
-- ============================================================
create table wide_bit (id int primary key, b bit(64), d decimal(65,60),
    g decimal(65,60) generated always as (least(b, d)) stored,
    r decimal(65,60) generated always as (least(d, b)) stored);
insert into wide_bit (id, b, d) values (1, 100, '0.123456789012345678901234567890123456789012345678901234567891');
insert into wide_bit (id, b, d) values (2, 9999999999999999, '99999.123456789012345678901234567890123456789012345678901234567891');
insert into wide_bit (id, b, d) values (3, 10000000000000000, '0.5');
select id, g, r, greatest(b, d), greatest(d, b) from wide_bit order by id;
create table wide_bit_raw (b bit(64), d decimal(65,60));
insert into wide_bit_raw values (10000000000000000, 0.5);
select least(b, d) from wide_bit_raw;

-- ============================================================
-- (14) an enclosing function holds its repaired operand's domain
-- ============================================================
create table nested_g (id int primary key, b bit(64), a decimal(16,0), d decimal(18,2),
    g decimal(38,2) generated always as (coalesce(greatest(b, a), d)) stored,
    n decimal(38,2) generated always as (greatest(b, d, null)) stored);
insert into nested_g (id, b, a, d) values (1, 9999999999999999, 1, 12.34), (2, 10000000000000000, 1, 12.34);
select id, g, n from nested_g order by id;

-- ============================================================
-- (15) IN, NOT IN and BETWEEN keep in-range literals in the column type and
--      compare an out-of-range literal in a wider domain: the CHECK decides,
--      never a DECIMAL range error
-- ============================================================
create table in_ck (id int primary key, d decimal(4,2),
    g bool generated always as (d in (5, 500)) stored,
    n bool generated always as (d not in (5, 500)) stored,
    constraint ck_in check (d in (5, 500, 7)));
insert into in_ck (id, d) values (1, 5.00), (2, 7.00);
insert into in_ck (id, d) values (3, 6.00);
select id, d, g, n from in_ck order by id;
create table not_in_ck (id int primary key, d decimal(4,2),
    constraint ck_not_in check (d not in (5, 500)));
insert into not_in_ck values (1, 6.00);
insert into not_in_ck values (2, 5.00);
select id, d from not_in_ck order by id;
create table between_ck (id int primary key, d decimal(4,0),
    constraint ck_between check (d between 0 and 5),
    constraint ck_wide check (d between -1 and 50000));
insert into between_ck values (1, 5), (2, 0);
insert into between_ck values (3, 6);
select id, d from between_ck order by id;
create table identity_cast (id int primary key, tm time(0),
    g bigint generated always as (cast(cast(5 + tm as bigint) as bigint)) stored);
insert into identity_cast (id, tm) values (1, '00:00:01'), (2, '838:59:59'), (3, '-838:59:59');
select id, g from identity_cast order by id;

-- ============================================================
-- (16) Integer casts check precision before scaling. Width 16 is the
--      largest SQL Decimal64. The overflow used to write -0.6 or 0.6.
-- ============================================================
create table scaled_s (id int primary key, n bigint);
create table scaled_u (id int primary key, n bigint unsigned);
insert into scaled_s values (1, 1844674407370955161), (2, -1844674407370955161),
    (3, 999999999999999), (4, -999999999999999), (5, 9999999999999), (6, -9999999999999), (7, 0);
insert into scaled_u values (8, 1844674407370955161), (9, 999999999999999), (10, 9999999999999), (11, 0);
show create table scaled_s;
show create table scaled_u;

-- Separate copy sources keep exactly one invalid value per physical scan.
create table scaled_copy_s (id int primary key, n bigint);
create table scaled_copy_n (id int primary key, n bigint);
create table scaled_copy_u (id int primary key, n bigint unsigned);
insert into scaled_copy_u select * from scaled_u where id in (8, 11);
insert into scaled_copy_s select * from scaled_s where id in (1, 7);
insert into scaled_copy_n select * from scaled_s where id in (2, 7);
create table scaled_copy_ok (id int primary key, n bigint);
insert into scaled_copy_ok select * from scaled_s where id in (3, 4, 7);
alter table scaled_copy_ok modify column n decimal(16,1), algorithm=copy;
select * from scaled_copy_ok order by id;

create table scaled_16_1 (id int primary key, n decimal(16,1));
insert into scaled_16_1 select * from scaled_s where id in (3, 4);
insert into scaled_16_1 select * from scaled_u where id = 9;
insert into scaled_16_1 select * from scaled_s where id in (1, 7);
insert into scaled_16_1 select * from scaled_s where id = 2;
insert into scaled_16_1 select * from scaled_u where id = 8;
select * from scaled_16_1 order by id;
show create table scaled_16_1;
alter table scaled_copy_s modify column n decimal(16,1), algorithm=copy;
alter table scaled_copy_n modify column n decimal(16,1), algorithm=copy;
alter table scaled_copy_u modify column n decimal(16,1), algorithm=copy;

create table scaled_10_10 (id int primary key, n decimal(10,10));
insert into scaled_10_10 select * from scaled_s where id = 7;
insert into scaled_10_10 select * from scaled_u where id = 11;
insert into scaled_10_10 select * from scaled_s where id = 1;
insert into scaled_10_10 select * from scaled_s where id = 2;
insert into scaled_10_10 select * from scaled_u where id = 8;
select * from scaled_10_10 order by id;
show create table scaled_10_10;
alter table scaled_copy_s modify column n decimal(10,10), algorithm=copy;
alter table scaled_copy_n modify column n decimal(10,10), algorithm=copy;
alter table scaled_copy_u modify column n decimal(10,10), algorithm=copy;

create table scaled_38_25 (id int primary key, n decimal(38,25));
insert into scaled_38_25 select * from scaled_s where id in (5, 6);
insert into scaled_38_25 select * from scaled_u where id = 10;
insert into scaled_38_25 select * from scaled_s where id in (1, 7);
insert into scaled_38_25 select * from scaled_s where id = 2;
insert into scaled_38_25 select * from scaled_u where id = 8;
select * from scaled_38_25 order by id;
show create table scaled_38_25;
alter table scaled_copy_s modify column n decimal(38,25), algorithm=copy;
alter table scaled_copy_n modify column n decimal(38,25), algorithm=copy;
alter table scaled_copy_u modify column n decimal(38,25), algorithm=copy;

create table scaled_38_38 (id int primary key, n decimal(38,38));
insert into scaled_38_38 select * from scaled_s where id = 7;
insert into scaled_38_38 select * from scaled_u where id = 11;
insert into scaled_38_38 select * from scaled_s where id = 1;
insert into scaled_38_38 select * from scaled_s where id = 2;
insert into scaled_38_38 select * from scaled_u where id = 8;
select * from scaled_38_38 order by id;
show create table scaled_38_38;
alter table scaled_copy_s modify column n decimal(38,38), algorithm=copy;
alter table scaled_copy_n modify column n decimal(38,38), algorithm=copy;
alter table scaled_copy_u modify column n decimal(38,38), algorithm=copy;

create table scaled_65_60 (id int primary key, n decimal(65,60));
insert into scaled_65_60 select id, n from scaled_s where id = 7;
insert into scaled_65_60 select * from scaled_s where id = 1;
insert into scaled_65_60 select * from scaled_s where id = 2;
insert into scaled_65_60 select * from scaled_u where id = 8;
select * from scaled_65_60 order by id;
show create table scaled_65_60;
alter table scaled_copy_s modify column n decimal(65,60), algorithm=copy;
alter table scaled_copy_n modify column n decimal(65,60), algorithm=copy;
alter table scaled_copy_u modify column n decimal(65,60), algorithm=copy;

show create table scaled_copy_s;
show create table scaled_copy_n;
show create table scaled_copy_u;
select * from scaled_copy_s order by id;
select * from scaled_copy_n order by id;
select * from scaled_copy_u order by id;
show create table scaled_s;
show create table scaled_u;
select * from scaled_s order by id;
select * from scaled_u order by id;

-- An INSERT VALUES literal must reject an out-of-range coefficient before
-- it can wrap into the declared precision with the opposite sign.
create table values_16_16 (id int primary key, d decimal(16,16));
insert into values_16_16 values (1, 0);
insert into values_16_16 values (2, 1844);
insert into values_16_16 values (2, -1844);
insert into values_16_16 values (2, 0x734);
insert into values_16_16 values (2, '1844');
select id, d from values_16_16 order by id;

create table values_16_2 (id int primary key, d decimal(16,2));
insert into values_16_2 values (1, 99999999999999.99), (2, 99999999999999);
insert into values_16_2 values (3, 184467440737095516);
insert into values_16_2 values (3, -184467440737095516);
select id, d from values_16_2 order by id;

-- Decimal same-scale assignment checks its target, including wider carriers.
create table narrow_g (id int primary key, b bit(8), d decimal(4,2),
    g decimal(4,2) generated always as (greatest(b,d)) stored, unique key uk_g(g));
insert into narrow_g (id,b,d) values (1,99,12.34);
insert into narrow_g (id,b,d) values (2,100,12.34);
update narrow_g set b=255 where id=1;
select id,g from narrow_g force index (uk_g) where g=99.00;
select count(*) from narrow_g;
create table narrow128 (id int primary key, b bit(64), d decimal(4,2),
    g decimal(18,2) generated always as (greatest(b,d)) stored);
insert into narrow128 (id,b,d) values (1,184467440737095516,12.34);
select count(*) from narrow128;
create table narrow256 (id int primary key, b bit(64), d decimal(65,60),
    g decimal(65,60) generated always as (greatest(b,d)) stored);
insert into narrow256 (id,b,d) values (1,100000,0);
select count(*) from narrow256;

-- Hex and bit literals are unsigned integers even on the wide VALUES path.
create table hx (id int primary key, d decimal(65,60));
insert into hx values (1,1), (2,0x01), (3,0b1), (4,0x00), (5,(0x01)), (6,(0b1));
insert into hx values (7,131072);
insert into hx values (7,0x020000);
insert into hx values (7,1), (8,(0x020000));
select id,d from hx order by id;
create table hx64 (id int primary key, d decimal(4,2));
insert into hx64 values (1,(0x09)), (2,(0b1001));
select id,d from hx64 order by id;
create table hx128 (id int primary key, d decimal(18,2));
insert into hx128 values (1,(0x09)), (2,(0b1001));
select id,d from hx128 order by id;

-- Both fractions must survive the nested comparison and the unique index.
create table precise_g (id int primary key, b bit(64), a decimal(16,0), d decimal(65,60),
    g decimal(65,60) generated always as (least(greatest(b,a),d)) stored, unique key uk_g(g));
insert into precise_g (id,b,a,d) values (1,1,0,'0.5'),
    (2,1,0,'0.500000000000000000000000000000000000000000000000000000000001');
insert into precise_g (id,b,a,d) values (3,10000000000000000,0,'0.4');
select id, g, g=d from precise_g order by id;

-- Selected-value oracles exercise the binders, including the UNION coercion.
create table resolution_values (id int primary key, b bit(8), d decimal(4,2));
insert into resolution_values values (1,99,12.34);
select case when id=1 then b else d end, if(id=1,d,b), iff(id=1,b,d),
    coalesce(b,d), greatest(b,d), least(b,d) from resolution_values;
select b as n from resolution_values union all select d from resolution_values order by n;
create table case_lazy (id int primary key, b bit(64), a decimal(16,0), d decimal(65,60));
insert into case_lazy values (1,10000000000000000,0,'0.5');
select case when id=1 then d else least(greatest(b,a),d) end from case_lazy;
select case when id=2 then d else least(greatest(b,a),d) end from case_lazy;
create table enum_ordinal (id int primary key, e enum('a','b','c','d','e','f','g','h','i','j'));
insert into enum_ordinal values (1,'i'), (2,'j');
create table enum_scaled (id int primary key, d decimal(3,2));
insert into enum_scaled select id,e from enum_ordinal where id=1;
insert into enum_scaled select id,e from enum_ordinal where id=2;
select * from enum_scaled order by id;

set session sql_mode = @old_sql_mode;
select @@sql_mode = @old_sql_mode;
create table flow_g (id int primary key, b bit(64), a decimal(16,0), d decimal(65,60),
    g decimal(65,60) as (least(coalesce(greatest(b,a),a),d)) stored, unique key uk_g(g));
insert into flow_g(id,b,a,d) values
    (1,1,0,'0.5'), (2,1,0,'0.500000000000000000000000000000000000000000000000000000000001');
select id,g,g=d from flow_g order by id;
select id,if(id=1,greatest(b,a),d),case when id=1 then greatest(b,a) else d end,
    coalesce(d,greatest(b,a)) from flow_g order by id;
insert into flow_g(id,b,a,d) values (3,1,0,'0.5');
select id from flow_g force index(uk_g) where g='0.500000000000000000000000000000000000000000000000000000000001';

-- COPY binds generated columns against the finalized schema and index keys.
create table copy_move_input (id int primary key, a int, b int,
    g int as (a+b) stored, unique key uk(g));
insert into copy_move_input(id,a,b) values (1,1,10);
alter table copy_move_input change a a int first, algorithm=copy;
insert into copy_move_input(id,a,b) values (2,2,10);
update copy_move_input set a=5 where id=1;
select id,g from copy_move_input order by id;
select id from copy_move_input force index(uk) where g=15;
select instr(upper(rel_createsql),'AS (NULL)')=0 and instr(rel_createsql,'a + b')>0 as real_expression
from mo_catalog.mo_tables where reldatabase='decimal_int_width_34559' and relname='copy_move_input';

create table copy_move_generated (id int primary key, g int as (id) stored, a int, b int);
insert into copy_move_generated(id,a,b) values (1,1,100);
alter table copy_move_generated modify g int as (b) stored first, algorithm=copy;
select id,g from copy_move_generated;
alter table copy_move_generated modify g int as (a+1) stored after b, algorithm=copy;
insert into copy_move_generated(id,a,b) values (2,4,120);
select id,g from copy_move_generated order by id;

create table copy_same_display (id int primary key, `1` int, g int as (1) stored, unique key uk(g));
insert into copy_same_display(id,`1`) values (1,7);
alter table copy_same_display modify g int as (`1`) stored, algorithm=copy;
select id,g from copy_same_display force index(uk) where g=7;
insert into copy_same_display(id,`1`) values (2,7);
select count(*) from copy_same_display;

create table copy_retype (id int primary key, d decimal(10,2),
    g decimal(20,2) as (d+1) stored, unique key uk(g));
insert into copy_retype(id,d) values (1,1.25);
alter table copy_retype change d d decimal(12,4), algorithm=copy;
select id,d,g from copy_retype;
alter table copy_retype change d d decimal(24,4), algorithm=copy;
insert into copy_retype(id,d) values (2,2.25);
select id,g from copy_retype force index(uk) where g=3.25;
create table copy_retype_clone clone copy_retype;
alter table copy_retype_clone add column note int, algorithm=copy;
alter table copy_retype_clone modify g decimal(22,2) as (d+1) stored, algorithm=copy;
select id,g from copy_retype_clone order by id;

-- NULL result arms do not change the scale of the concrete DECIMAL arms.
create table case_null (id int primary key, b bit(64), a decimal(16,0), d decimal(65,60));
insert into case_null values
    (1,10000000000000000,0,'0.4'), (2,10000000000000000,0,'0.25'),
    (3,10000000000000000,0,'0.500000000000000000000000000000000000000000000000000000000001');
select id, (case id when 1 then greatest(b,a) when 2 then d when 3 then d end)=d as simple_exact,
    (case when id=1 then greatest(b,a) when id>1 then d else null end)=d as searched_exact,
    coalesce(if(id=1,greatest(b,a),null),iff(id>1,d,null))=d as nested_exact
from case_null where id>1 order by id;
select case when id=1 then greatest(b,a) when id=2 then d end from case_null where id=1;

drop database decimal_int_width_34559;
