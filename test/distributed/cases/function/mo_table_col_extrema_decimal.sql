-- Regression coverage for MatrixOne issue #33205.
-- mo_table_col_min/max must return DECIMAL extrema formatted with the
-- column's declared scale instead of the unscaled internal integer.
-- A never-populated table and an absent column must keep returning SQL NULL.
drop database if exists decimal_extrema_33205;
create database decimal_extrema_33205;
create table decimal_extrema_33205.extrema(neg_a decimal(10,3), d64 decimal(10,3), b int, d128 decimal(19,4), neg_b decimal(10,3), dzero decimal(6,0));
insert into decimal_extrema_33205.extrema values(-1, -12.500, 10, -0.5000, null, -5);
select mo_ctl('dn', 'flush', 'decimal_extrema_33205.extrema');
insert into decimal_extrema_33205.extrema values(null, 7.250, 20, 7.2500, -2, 42);
insert into decimal_extrema_33205.extrema values(null, 12345.678, 30, 99999999999999.9999, null, 999999);
select mo_ctl('dn', 'flush', 'decimal_extrema_33205.extrema');
-- Each flush has an all-NULL block for a different negative column.
-- Neither block order may contribute a spurious zero (#34689).
select min(d64), max(d64), min(dzero), max(dzero), min(d128), max(d128), max(neg_a), max(neg_b), count(neg_b) from decimal_extrema_33205.extrema;
-- Derived DISTINCT elimination must preserve extrema across NULL blocks (#34057).
select min(d64), max(d64), max(neg_a), max(neg_b) from (select distinct d64, neg_a, neg_b from decimal_extrema_33205.extrema) q;
select mo_table_col_min('decimal_extrema_33205', 'extrema', 'd128'), mo_table_col_max('decimal_extrema_33205', 'extrema', 'd128');
select mo_table_col_min('decimal_extrema_33205', 'extrema', 'd64'), mo_table_col_max('decimal_extrema_33205', 'extrema', 'd64');
select mo_table_col_min('decimal_extrema_33205', 'extrema', 'dzero'), mo_table_col_max('decimal_extrema_33205', 'extrema', 'dzero');
select mo_table_col_min('decimal_extrema_33205', 'extrema', 'b'), mo_table_col_max('decimal_extrema_33205', 'extrema', 'b');
create table decimal_extrema_33205.never_inserted(a int, d64 decimal(10,3), b int, d128 decimal(19,4), c int, dzero decimal(6,0));
select mo_table_col_min('decimal_extrema_33205', 'never_inserted', 'd128'), mo_table_col_max('decimal_extrema_33205', 'never_inserted', 'd128');
select mo_table_col_max('decimal_extrema_33205', 'extrema', 'absent');
drop database decimal_extrema_33205;
