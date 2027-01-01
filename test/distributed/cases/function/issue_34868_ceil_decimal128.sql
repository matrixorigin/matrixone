-- DECIMAL128 CEIL must not clamp a requested scale above 39 to 19 (issue #34868).
select cast(ceil(cast('1.00000000000000000001' as decimal(38,20)),40) as char) as ceil_pos_40,
       cast(ceil(cast('1.00000000000000000001' as decimal(38,20)),39) as char) as ceil_pos_39,
       cast(floor(cast('1.00000000000000000001' as decimal(38,20)),40) as char) as floor_pos_40;
select cast(ceil(cast('-1.00000000000000000001' as decimal(38,20)),40) as char) as ceil_neg_40,
       cast(ceil(cast('-1.00000000000000000001' as decimal(38,20)),39) as char) as ceil_neg_39,
       cast(floor(cast('-1.00000000000000000001' as decimal(38,20)),40) as char) as floor_neg_40;
select cast(ceil(cast('1.00000000000000000001' as decimal(38,20)),19) as char) as ceil_pos_19,
       cast(ceil(cast('-1.00000000000000000001' as decimal(38,20)),19) as char) as ceil_neg_19,
       cast(floor(cast('1.00000000000000000001' as decimal(38,20)),19) as char) as floor_pos_19,
       cast(floor(cast('-1.00000000000000000001' as decimal(38,20)),19) as char) as floor_neg_19;
select ceil(cast(null as decimal(38,20)),40) as ceil_null,
       floor(cast(null as decimal(38,20)),40) as floor_null;
-- The public DECIMAL128 entry must compare the INT64 scale without narrowing.
select cast(ceil(cast('1.00000000000000000001' as decimal(38,20)),2147483648) as char) as ceil_pos_int64,
       cast(ceil(cast('-1.00000000000000000001' as decimal(38,20)),2147483648) as char) as ceil_neg_int64;
select ceil(cast('1.00000000000000000001' as decimal(38,20)),-19) as ceil_quantum;
select ceil(cast('1.00000000000000000001' as decimal(38,20)),-2147483649);
