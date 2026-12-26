-- #36227: explicit COLLATE on either LIKE operand has coercibility zero.
-- The pattern-side column/literal and the subject-side column must both
-- override the declared utf8mb4_0900_ai_ci default, including parentheses.
drop database if exists like_explicit_collation;
create database like_explicit_collation;
use like_explicit_collation;

create table qcoll (
  id int primary key,
  v varchar(30) collate utf8mb4_0900_ai_ci,
  p varchar(30) collate utf8mb4_0900_ai_ci
);
insert into qcoll values
  (1, 'A', 'a'),
  (2, 'a', 'a'),
  (3, 'Ab', 'a%'),
  (4, null, 'a'),
  (5, 'A', null),
  (6, 'A', '_');

-- The ordinary declared 0900 path remains unchanged when neither operand is
-- explicit, and an explicit non-0900 literal stays on the existing path.
select id from qcoll where v like p order by id;
select id from qcoll where v like ('a' collate utf8mb4_bin) order by id;
-- A pattern-side column COLLATE overrides the subject's declared collation.
select id from qcoll where v like (p collate utf8mb4_0900_as_cs) order by id;
-- A pattern-side literal COLLATE follows the same precedence rule.
select id from qcoll where v like ('a' collate utf8mb4_0900_as_cs) order by id;
-- The subject-side explicit collation also overrides the implicit pattern.
select id from qcoll where (v collate utf8mb4_0900_as_cs) like p order by id;
-- Matching explicit collations on both sides are valid.
select id from qcoll where (v collate utf8mb4_0900_ai_ci) like (p collate utf8mb4_0900_ai_ci) order by id;
-- Different explicit collations are an illegal mix, not a subject-side fallback.
select id from qcoll where (v collate utf8mb4_0900_ai_ci) like (p collate utf8mb4_0900_as_cs) order by id;

select id from qcoll where v like ((p) collate utf8mb4_bin) order by id;
select id from qcoll where v like (concat(p,'') collate utf8mb4_0900_as_cs) order by id;
select id from qcoll where (v collate utf8mb4_0900_ai_ci) like (concat(p,'') collate utf8mb4_0900_as_cs) order by id;
prepare pattern_stmt from 'select id from qcoll where v like (? collate utf8mb4_0900_as_cs) order by id';
set @pat = 'a%';
execute pattern_stmt using @pat;
deallocate prepare pattern_stmt;
drop database like_explicit_collation;
