drop database if exists unpivot_10909;
create database unpivot_10909;
use unpivot_10909;

-- A derived source preserves duplicate rows, zero values and the retained columns.
create table pvt (vendor_id int, emp1 int, emp2 int, note varchar(4));
select count(*) from pvt unpivot (amount for employee in (emp1, emp2)) u;
insert into pvt values (1, 4, null, 'x'), (1, 4, null, 'x'), (2, 0, 9, 'y'), (3, null, null, 'z');
-- @metacmp(true)
select u.vendor_id, u.employee, u.amount, u.note
from (select vendor_id, emp1, emp2, note from pvt) p
unpivot (amount for employee in (emp1, emp2)) as u
order by u.vendor_id, u.employee, u.amount, u.note;
select u.employee from pvt unpivot (amount for employee in (emp1, emp2)) u
where u.amount = 0;
-- @metacmp(true)
select u.employee, u.amount
from (select cast(emp1 as decimal(10, 3)) a, cast(emp2 as decimal(10, 3)) b from pvt where vendor_id = 2) p
unpivot (amount for employee in (a, b)) as u order by u.employee;

-- A real table supports a bare result alias and retains VARCHAR metadata.
create table letters (
  id int,
  a char(4) collate utf8mb4_unicode_ci,
  b char(4) collate utf8mb4_unicode_ci,
  raw_a varchar(4) collate utf8mb4_unicode_ci,
  raw_b varchar(4) collate utf8mb4_unicode_ci
);
insert into letters values (1, 'M', '好', 'M', '好'), (2, null, 'Z', null, 'Z'), (3, null, null, null, null);
-- @metacmp(true)
select u.id, u.k, u.v from letters unpivot (v for k in (raw_a, raw_b)) u
order by u.id, u.k;

-- Storage reads and derived CHAR expressions may have different padding.
-- HEX makes the original bytes observable even when retrieved as JDBC strings.
set @unpivot_saved_sql_mode = @@session.sql_mode;
set session sql_mode = '';
-- @metacmp(true)
select u.id, u.k, u.v, hex(u.v), char_length(u.v), octet_length(u.v), collation(u.v)
from letters unpivot (v for k in (a, b)) u order by u.id, u.k;
select u.id, u.k, hex(u.v), char_length(u.v), octet_length(u.v), collation(u.v)
from letters unpivot (v for k in (a)) u order by u.id, u.k;
-- @metacmp(true)
select u.id, u.k, u.v, hex(u.v), char_length(u.v), octet_length(u.v), collation(u.v)
from (select id, cast(raw_a as char(4)) collate utf8mb4_unicode_ci a,
      cast(raw_b as char(4)) collate utf8mb4_unicode_ci b from letters) d
unpivot (v for k in (a, b)) as u order by u.id, u.k;
select u.id, u.k, hex(u.v), char_length(u.v), octet_length(u.v), collation(u.v)
from (select id, cast(raw_a as char(4)) collate utf8mb4_unicode_ci a from letters) d
unpivot (v for k in (a)) as u order by u.id, u.k;

set session sql_mode = 'PAD_CHAR_TO_FULL_LENGTH';
select u.id, u.k, hex(u.v), char_length(u.v), octet_length(u.v), collation(u.v)
from letters unpivot (v for k in (a, b)) u order by u.id, u.k;
select u.id, u.k, hex(u.v), char_length(u.v), octet_length(u.v), collation(u.v)
from letters unpivot (v for k in (a)) u order by u.id, u.k;
select u.id, u.k, hex(u.v), char_length(u.v), octet_length(u.v), collation(u.v)
from (select id, cast(raw_a as char(4)) collate utf8mb4_unicode_ci a,
      cast(raw_b as char(4)) collate utf8mb4_unicode_ci b from letters) d
unpivot (v for k in (a, b)) as u order by u.id, u.k;
select u.id, u.k, hex(u.v), char_length(u.v), octet_length(u.v), collation(u.v)
from (select id, cast(raw_a as char(4)) collate utf8mb4_unicode_ci a from letters) d
unpivot (v for k in (a)) as u order by u.id, u.k;
set session sql_mode = @unpivot_saved_sql_mode;

-- Declared widths must match even for an empty input.
select u.v
from (select cast(raw_a as char(4)) a, cast(raw_b as char(5)) b from letters where id = 0) d
unpivot (v for k in (a, b)) as u;
-- Consumed columns are outside the result alias's scope.
select u.emp1 from pvt unpivot (amount for employee in (emp1, emp2)) u;

drop database unpivot_10909;
