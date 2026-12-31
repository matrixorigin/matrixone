-- DECIMAL128 FLOOR must compare the INT64 precision without narrowing (issue #34943).
-- Large positive precisions preserve DECIMAL(38,20) values and metadata; CEIL is the unchanged control.
select floor(cast('1.00000000000000000001' as decimal(38,20)),2147483647) as floor_pos, floor(cast('-1.00000000000000000001' as decimal(38,20)),2147483647) as floor_neg, ceil(cast('1.00000000000000000001' as decimal(38,20)),2147483647) as ceil_pos, ceil(cast('-1.00000000000000000001' as decimal(38,20)),2147483647) as ceil_neg;
select floor(cast('1.00000000000000000001' as decimal(38,20)),2147483648) as floor_pos, floor(cast('-1.00000000000000000001' as decimal(38,20)),2147483648) as floor_neg, ceil(cast('1.00000000000000000001' as decimal(38,20)),2147483648) as ceil_pos, ceil(cast('-1.00000000000000000001' as decimal(38,20)),2147483648) as ceil_neg;
select floor(cast('1.00000000000000000001' as decimal(38,20)),2147483649) as floor_pos, floor(cast('-1.00000000000000000001' as decimal(38,20)),2147483649) as floor_neg, ceil(cast('1.00000000000000000001' as decimal(38,20)),2147483649) as ceil_pos, ceil(cast('-1.00000000000000000001' as decimal(38,20)),2147483649) as ceil_neg;
select floor(cast('1.00000000000000000001' as decimal(38,20)),4294967296) as floor_pos, floor(cast('-1.00000000000000000001' as decimal(38,20)),4294967296) as floor_neg, ceil(cast('1.00000000000000000001' as decimal(38,20)),4294967296) as ceil_pos, ceil(cast('-1.00000000000000000001' as decimal(38,20)),4294967296) as ceil_neg;
select floor(cast(null as decimal(38,20)),2147483648) as floor_null, ceil(cast(null as decimal(38,20)),2147483648) as ceil_null;
select floor(cast('1.00000000000000000001' as decimal(38,20)),-17) as floor_pos_neg17, floor(cast('-1.00000000000000000001' as decimal(38,20)),-17) as floor_neg_neg17;
select floor(cast('1.00000000000000000001' as decimal(38,20)),-18) as floor_zero;
select floor(cast('1.00000000000000000001' as decimal(38,20)),-2147483649) as floor_zero_int64;
select floor(cast('-1.00000000000000000001' as decimal(38,20)),-2147483649) as floor_overflow_int64;
