                           -- test case for conv function (issue #22963)
-- conv(n, from_base, to_base) - converts numbers between different number bases

-- ============================================
-- basic conversion tests
-- ============================================
-- basic test cases for conv function (issue #22963)
-- quick verification test suite
drop database if exists conv_func;
create database conv_func;
use conv_func;
-- test 1: basic hex to decimal (from issue example)
select conv('a', 16, 10) as result1;
-- expected: 10

-- test 3: binary to decimal
select conv('1010', 2, 10) as result3;
-- expected: 10

-- test 4: decimal to binary
select conv('10', 10, 2) as result4;
-- expected: 1010

-- test 5: octal to decimal
select conv('12', 8, 10) as result5;
-- expected: 10

-- test 7: null handling
select conv(null, 10, 16) as result7;
-- expected: null

-- test 1: hexadecimal to decimal
select conv('a', 16, 10) as hex_to_dec;
-- expected: 10

select conv('ff', 16, 10) as hex_to_dec;
-- expected: 255

select conv('1a', 16, 10) as hex_to_dec;
-- expected: 26

-- test 3: binary to decimal
select conv('1010', 2, 10) as bin_to_dec;
-- expected: 10

select conv('11111111', 2, 10) as bin_to_dec;
-- expected: 255

-- test 4: decimal to binary
select conv('10', 10, 2) as dec_to_bin;
-- expected: 1010

select conv('255', 10, 2) as dec_to_bin;
-- expected: 11111111

-- test 5: octal to decimal
select conv('12', 8, 10) as oct_to_dec;
-- expected: 10

select conv('377', 8, 10) as oct_to_dec;
-- expected: 255

-- test 6: decimal to octal
select conv('10', 10, 8) as dec_to_oct;
-- expected: 12

select conv('255', 10, 8) as dec_to_oct;
-- expected: 377

-- ============================================
-- cross-base conversion tests
-- ============================================

-- test 8: hexadecimal to binary
select conv('ff', 16, 2) as hex_to_bin;
-- expected: 11111111

-- test 10: hexadecimal to octal
select conv('ff', 16, 8) as hex_to_oct;
-- expected: 377

-- ============================================
-- edge cases and special values
-- ============================================

-- test 11: zero value
select conv('0', 10, 2) as zero_dec_to_bin;
-- expected: 0

select conv('0', 16, 10) as zero_hex_to_dec;
-- expected: 0

select conv('-1', 10, 2) as negative_dec_to_bin;
-- expected: 1111111111111111111111111111111111111111111111111111111111111111

-- test 13: large numbers
select conv('ffffffffffffffff', 16, 10) as large_hex_to_dec;
-- expected: 18446744073709551615

-- test 14: case insensitivity (hex letters)
select conv('abc', 16, 10) as lowercase_hex;
-- expected: 2748

select conv('abc', 16, 10) as uppercase_hex;
-- expected: 2748

select conv('abc', 16, 10) as mixed_case_hex;
-- expected: 2748

-- ============================================
-- different base tests (2-36)
-- ============================================

-- test 15: base 36 (maximum base)
select conv('z', 36, 10) as base36_to_dec;
-- expected: 35

select conv('10', 36, 10) as base36_to_dec;
-- expected: 36

-- test 16: base 3
select conv('12', 3, 10) as base3_to_dec;
-- expected: 5

select conv('5', 10, 3) as dec_to_base3;
-- expected: 12

-- test 17: base 5
select conv('24', 5, 10) as base5_to_dec;
-- expected: 14

select conv('14', 10, 5) as dec_to_base5;
-- expected: 24

-- ============================================
-- null and invalid input tests (matching)
-- ============================================

-- test 18: null inputs
select conv(null, 10, 16) as null_number;
-- expected: null

-- ============================================
-- numeric input tests (matching)
-- ============================================

select conv(255, 10, 2) as numeric_input_bin;
-- expected: 11111111

-- ============================================
-- whitespace and special characters
-- ============================================

-- test 24: empty string
select conv('', 10, 16) as empty_string;
-- expected: 0 or null

-- ============================================
-- practical use cases
-- ============================================

-- test 26: color code conversion (hex to decimal)
select conv('ff', 16, 10) as red,
       conv('00', 16, 10) as green,
       conv('00', 16, 10) as blue;
-- expected: 255, 0, 0

-- test 27: permission bits (octal to binary)
select conv('755', 8, 2) as file_permissions;
-- expected: 111101101

-- ============================================
-- combined with other functions
-- ============================================

-- test 29: conv with upper/lower
select upper(conv('255', 10, 16)) as upper_hex;
-- expected: ff

select lower(conv('255', 10, 16)) as lower_hex;
-- expected: ff

-- test 30: conv in where clause
create table if not exists test_conv (
    id int,
    hex_value varchar(20)
);

insert into test_conv values (1, 'a'), (2, 'ff'), (3, '1a');

select id, hex_value, conv(hex_value, 16, 10) as decimal_value
from test_conv
where conv(hex_value, 16, 10) > 15;
-- expected: rows where decimal value > 15

drop table if exists test_conv;

-- ============================================
-- MO vs MySQL differing cases (issue #23845)
-- ============================================

-- ============================================
-- MO vs MySQL differing cases (issue #23845)
-- All failures are case sensitivity: MySQL returns uppercase, MO returns lowercase
-- ============================================
-- test 2: decimal to hex
select conv('255', 10, 16) as result2;
-- expected: ff

-- test 6: negative number
select conv('-1', 10, 16) as result6;
-- expected: ffffffffffffffff

-- test 2: decimal to hexadecimal
select conv('10', 10, 16) as dec_to_hex;
-- expected: a

select conv('255', 10, 16) as dec_to_hex;
-- expected: ff

select conv('26', 10, 16) as dec_to_hex;
-- expected: 1a

-- test 7: binary to hexadecimal
select conv('11111111', 2, 16) as bin_to_hex;
-- expected: ff

-- test 9: octal to hexadecimal
select conv('377', 8, 16) as oct_to_hex;
-- expected: ff

-- test 12: negative numbers
select conv('-10', 10, 16) as negative_dec_to_hex;
-- expected: fffffffffffffff6 (64-bit two's complement)

select conv('18446744073709551615', 10, 16) as large_dec_to_hex;
-- expected: ffffffffffffffff

select conv('35', 10, 36) as dec_to_base36;
-- expected: z

-- test 22: leading/trailing whitespace
select conv(' 10 ', 10, 16) as whitespace_input;
-- expected: a (whitespace should be trimmed)

-- test 23: plus sign
select conv('+10', 10, 16) as plus_sign;
-- expected: a

-- test 25: ip address conversion (decimal to hex)
select conv('192', 10, 16) as ip_part1,
       conv('168', 10, 16) as ip_part2,
       conv('1', 10, 16) as ip_part3,
       conv('1', 10, 16) as ip_part4;
-- expected: c0, a8, 1, 1

-- test 28: conv with concat
select concat('0x', conv('255', 10, 16)) as hex_with_prefix;
-- expected: 0xff

select conv('g', 16, 10) as result8;
-- expected: MO returns error on invalid character

select conv('10', 1, 10) as result9;
-- expected: null

select conv('abc', 16, 10) as result10;
-- expected: 2748

select conv('10', null, 16) as null_from_base;
-- expected: null

select conv('10', 10, null) as null_to_base;
-- expected: null

select conv('g', 16, 10) as invalid_hex_char;
-- expected: MO returns error on invalid character

select conv('2', 2, 10) as invalid_binary_char;
-- expected: MO returns error on invalid character

select conv('8', 8, 10) as invalid_octal_char;
-- expected: MO returns error on invalid character

select conv('10', 1, 10) as invalid_from_base;
-- expected: null

select conv('10', 10, 1) as invalid_to_base;
-- expected: null

select conv('10', 37, 10) as invalid_from_base_high;
-- expected: null

select conv('10', 10, 37) as invalid_to_base_high;
-- expected: null

select conv(10, 10, 16) as numeric_input;
-- expected: A

-- negative base semantics
select conv(-17, 10, -18) as negative_to_negative_base;
-- expected: -H

select conv(17, 10, -18) as positive_to_negative_base;
-- expected: H

select conv('-17', -10, 16) as negative_from_negative_base;
-- expected: FFFFFFFFFFFFFFEF

select conv('17', -10, 16) as positive_from_negative_base;
-- expected: 11

select conv('ffffffffffffffff', 16, -10) as unsigned_to_negative_base;
-- expected: -1

select conv('-9223372036854775808', 10, 16) as negative_int64_min;
-- expected: 8000000000000000

select conv('-9223372036854775809', 10, 16) as negative_below_int64_min;
-- expected: 7FFFFFFFFFFFFFFF

select conv('-18446744073709551615', 10, 16) as negative_uint64_max_minus_one;
-- expected: 1

select conv('-18446744073709551616', 10, 16) as negative_uint64_overflow;
-- expected: 0

select conv('10xyz', 10, 16) as invalid_suffix;
-- expected: MO returns error on prefix truncation / invalid suffix

-- overflow semantics (saturate to uint64 max)
select conv('18446744073709551616', 10, 16) as overflow_decimal_to_hex;
-- expected: FFFFFFFFFFFFFFFF

select conv('-18446744073709551616', 10, 16) as overflow_negative_decimal_to_hex;
-- expected: 0

select conv('10000000000000000', 16, 10) as overflow_hex_to_decimal;
-- expected: 18446744073709551615

-- plus-prefixed unsigned values above int64 must still use unsigned parsing
select conv('+9223372036854775808', 10, 16) as plus_prefixed_above_max_int64;
-- expected: 8000000000000000

select conv('+18446744073709551614', 10, 16) as plus_prefixed_near_uint64_max;
-- expected: FFFFFFFFFFFFFFFE

select conv('+FFFFFFFFFFFFFFFF', 16, 10) as plus_prefixed_hex_uint64_max;
-- expected: 18446744073709551615

select conv('+', 10, 16) as sign_only_invalid;
-- expected: MO returns error on sign-only invalid input

-- Typed constants and nullable columns must use the same conversion.
select conv(cast(15.5 as decimal(4,1)), 10, 16) as d, conv(true, 10, 16) as b, conv(date '2024-05-06', 10, 16) as dt;
create table conv_typed(id int, d decimal(22,2), b boolean, dt date, ts datetime, tm time);
insert into conv_typed values (1, 15.5, true, '2024-05-06', '2024-05-06 12:34:56', '12:34:56'), (2, null, null, null, null, null), (3, -17.9, false, '2025-01-01', '2025-01-01 00:00:00', '-12:30:00');
select id, conv(d, 10, -16) as d, conv(b, 10, 16) as b, conv(dt, 10, 16) as dt, conv(ts, 10, 16) as ts, conv(tm, 10, -16) as tm from conv_typed order by id;

drop database conv_func;
