-- Row ordering repeats each field except the last (#35514).
drop database if exists issue_35514_row_compare;
create database issue_35514_row_compare;
use issue_35514_row_compare;
create table t (id int primary key, e enum('1','9'), s set('a','b'));
insert into t values (1,'9','a,b'), (2,'1','b'), (3,null,null), (4,'9','a');

-- A non-strict insert stores the empty label at ordinal zero.
set @saved_mode_35514 = @@session.sql_mode;
set session sql_mode = '';
insert into t values (5,'x','');
set session sql_mode = @saved_mode_35514;

-- Equal labels fall through to id. The two rows labelled '9' straddle id 2.
select id, (length(e), id) < (select 1, 2) as len_lt,
       (concat(e, ''), id) < (select '9', 2) as label_lt,
       (length(s), id) >= (select 3, 1) as set_ge
from t order by id;
select id from t where (select '9', 2) <= (concat(e, ''), id) order by id;

-- Nested conversion, a label in the last field and an empty subquery.
select (cast(concat(e, '0') as unsigned), id) < (select 100, 2) as cast_lt,
       (id, length(e)) < (select 1, 2) as last_lt,
       (length(e), id) > (select 0, 0 from t where id = 0) as empty_gt
from t where id = 1;

-- The correlated cast reads '90' for label '9' (ordinal 2 would give '20').
select (50, 0) < (select cast(concat(t.e, '0') as unsigned), 1) as cast_gt_50 from t where id = 1;

-- The repeated field and the last field each issue one conversion warning.
select (9, 0) < (select cast(concat(t.e, 'x') as unsigned), 1) as warn_lt from t where id = 1;
show warnings;
select (0, 9) < (select 0, cast(concat(t.e, 'x') as unsigned)) as warn_last from t where id = 1;
show warnings;

-- Comparing text with a decimal converts it to DOUBLE, also once per field.
select (9.0, 0) < (select concat(t.e, 'x'), 1) as warn_implicit from t where id = 1;
show warnings;
select (concat(e, 'x'), 0) >= (select 9.0, 1) as warn_implicit_rev from t where id = 1;
show warnings;

-- A bare ENUM column compares by label with text and by ordinal with a number.
select id, (e, id) < (select '9', 2) as enum_text_lt, (e, id) < (select t.e, 2) as enum_enum_lt,
       (length(e), e) < (select 1, 2) as enum_number_lt
from t order by id;

-- The right operand also occurs in a branch computed for some rows only.
select id, (if(concat(e, '') = '1', length(e), 1), 0) < (select length(t.e), 1) as branch_enum,
       (case when concat(s, '') = 'b' then length(s) else 1 end, 0) < (select length(t.s), 1) as branch_set
from t order by id;

-- Filters and window keys can use the ordinal of a bare column.
select id, (length(e), 2) < (select count(*), 1 from t u where u.e = 1) as filter_number,
       (length(e), 0) < (select count(*), 1 from t u where u.e = '9') as filter_text,
       (length(e), row_number() over (order by e, id)) < (select 1, 4) as window_order
from t order by id;

-- A volatile sibling still prevents repeated evaluation.
select (concat(e, rand()), id) < (select '9', 2) from t;
drop database issue_35514_row_compare;
