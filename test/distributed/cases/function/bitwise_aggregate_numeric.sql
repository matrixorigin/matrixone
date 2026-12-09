-- @suit
-- @case
-- @desc:Bitwise aggregates on approximate and exact numeric columns
-- @label:bvt

DROP TABLE IF EXISTS bitwise_aggregate_numeric;
CREATE TABLE bitwise_aggregate_numeric (g INT, i INT, f FLOAT, d DOUBLE, d64 DECIMAL(16,6), d128 DECIMAL(38,8), d256 DECIMAL(50,8));
INSERT INTO bitwise_aggregate_numeric VALUES (1,3,3,3,3,3,3),(1,5,5,5,5,5,5),(2,-2,-2.5,-2.5,-2.5,-2.5,-2.5),(2,4,3.5,3.5,3.5,3.5,3.5),(2,NULL,NULL,NULL,NULL,NULL,NULL),(3,NULL,NULL,NULL,NULL,NULL,NULL);
SELECT g, BIT_AND(i) AS a, BIT_OR(i) AS o, BIT_XOR(i) AS x FROM bitwise_aggregate_numeric GROUP BY g ORDER BY g;
SELECT g, BIT_AND(f) AS a, BIT_OR(f) AS o, BIT_XOR(f) AS x FROM bitwise_aggregate_numeric GROUP BY g ORDER BY g;
SELECT g, BIT_AND(d) AS a, BIT_OR(d) AS o, BIT_XOR(d) AS x FROM bitwise_aggregate_numeric GROUP BY g ORDER BY g;
SELECT g, BIT_AND(d64) AS a, BIT_OR(d64) AS o, BIT_XOR(d64) AS x FROM bitwise_aggregate_numeric GROUP BY g ORDER BY g;
SELECT g, BIT_AND(d128) AS a, BIT_OR(d128) AS o, BIT_XOR(d128) AS x FROM bitwise_aggregate_numeric GROUP BY g ORDER BY g;
SELECT g, BIT_AND(d256) AS a, BIT_OR(d256) AS o, BIT_XOR(d256) AS x FROM bitwise_aggregate_numeric GROUP BY g ORDER BY g;
INSERT INTO bitwise_aggregate_numeric VALUES (4,0,1e20,-1e20,0,9007199254740993.5,-18446744073709551615.4);
SELECT BIT_AND(f) AS f, BIT_OR(d) AS d, BIT_XOR(d128) AS d128, BIT_XOR(d256) AS d256 FROM bitwise_aggregate_numeric WHERE g = 4;
SELECT BIT_AND(CAST(18446744073709551615.5 AS DECIMAL(38,1))) AS overflow;
DROP TABLE bitwise_aggregate_numeric;
