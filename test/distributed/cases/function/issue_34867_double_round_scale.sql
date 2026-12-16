-- Use integer predicates so approximate result comparison cannot hide subnormal differences.
select cast(x <> 0 as signed) as input_nonzero, cast(round(x, 307) = 0 and truncate(x, 307) = 0 as signed) as scale_307, cast(round(x, 308) = 0 and truncate(x, 308) = 0 as signed) as scale_308, cast(round(x, 309) = x and truncate(x, 309) = x as signed) as scale_309 from (select cast('4.9406564584124654e-324' as double) as x) as tiny;

drop database if exists math_issue_34867;
create database math_issue_34867;
use math_issue_34867;
create table scale_rows(id bigint primary key, x double, d bigint, expected_round double, expected_trunc double);
insert into scale_rows values (1, cast('4.9406564584124654e-324' as double), 308, 0, 0), (2, cast('-4.9406564584124654e-324' as double), 308, 0, 0), (3, cast('7e-309' as double), 308, cast('1e-308' as double), 0), (4, cast('-7e-309' as double), 308, cast('-1e-308' as double), 0), (5, cast('7e-309' as double), 309, cast('7e-309' as double), cast('7e-309' as double)), (6, 0.0071, 308, 0.0071, 0.0071), (7, 1.7e308, 308, 1.7e308, 1.7e308), (8, null, 308, null, null), (9, 1.25, null, null, null), (10, 0, 309, 0, 0), (11, cast('2.3e-308' as double), 308, cast('2e-308' as double), cast('2e-308' as double));
select id, cast(round(x, d) <=> expected_round as signed) as round_ok, cast(truncate(x, d) <=> expected_trunc as signed) as truncate_ok from scale_rows order by id;
drop database math_issue_34867;
