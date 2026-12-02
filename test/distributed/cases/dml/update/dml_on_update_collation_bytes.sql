-- @suit

-- @case
-- @desc: automatic ON UPDATE CURRENT_TIMESTAMP must follow committed byte
--        representations of assigned string columns: collation-equal but
--        byte-different assignments refresh the timestamp (issue #33660),
--        byte-identical assignments keep it. Affected-row metadata, explicit
--        timestamp expressions, ODKU, IGNORE and statement atomicity are
--        unchanged controls. Reported timestamps are fixed literals, so the
--        case never sleeps or reads the wall clock.
-- @label:bvt

drop table if exists onupdate_bytes_varchar;
create table onupdate_bytes_varchar(
  id int primary key,
  v varchar(32) collate utf8mb4_unicode_ci null,
  n int not null default 0,
  ts timestamp(6) default current_timestamp(6) on update current_timestamp(6)
);

-- issue payload: case change under utf8mb4_unicode_ci commits different bytes
insert into onupdate_bytes_varchar(id, v, n, ts)
values (1, 'a', 0, '2000-01-01 00:00:00.000000');
update onupdate_bytes_varchar set v = 'A' where id = 1;
-- ROW_COUNT must observe the UPDATE directly, so it is read immediately
-- after it, before any SELECT resets it; affected-row protocol metadata
-- keeps its current semantics
select row_count() as rc_collation_equal_byte_change;
select id, v, hex(v) as v_bytes,
       ts = '2000-01-01 00:00:00.000000' as ts_kept_fixed,
       ts > '2000-01-01 00:00:00.000000' as ts_refreshed
from onupdate_bytes_varchar where id = 1;

-- accent-equivalent change commits different bytes
update onupdate_bytes_varchar set v = 'e', ts = '2000-01-01 00:00:00.000000' where id = 1;
update onupdate_bytes_varchar set v = 'é' where id = 1;
select id, hex(v) as v_bytes,
       ts > '2000-01-01 00:00:00.000000' as ts_refreshed
from onupdate_bytes_varchar where id = 1;

-- expansion-equivalent change commits different bytes
update onupdate_bytes_varchar set v = 'ss', ts = '2000-01-01 00:00:00.000000' where id = 1;
update onupdate_bytes_varchar set v = 'ß' where id = 1;
select id, hex(v) as v_bytes,
       ts > '2000-01-01 00:00:00.000000' as ts_refreshed
from onupdate_bytes_varchar where id = 1;

-- varchar trailing space is a byte-significant committed difference
update onupdate_bytes_varchar set v = 'a', ts = '2000-01-01 00:00:00.000000' where id = 1;
update onupdate_bytes_varchar set v = 'a ' where id = 1;
select id, hex(v) as v_bytes,
       ts > '2000-01-01 00:00:00.000000' as ts_refreshed
from onupdate_bytes_varchar where id = 1;

-- exact byte no-op keeps the automatic timestamp
update onupdate_bytes_varchar set v = 'a ', ts = '2000-01-01 00:00:00.000000' where id = 1;
update onupdate_bytes_varchar set v = 'a ' where id = 1;
select row_count() as rc_exact_byte_noop;
select id, hex(v) as v_bytes,
       ts = '2000-01-01 00:00:00.000000' as ts_kept_fixed
from onupdate_bytes_varchar where id = 1;

-- empty-string and NULL transitions
update onupdate_bytes_varchar set v = '', ts = '2000-01-01 00:00:00.000000' where id = 1;
update onupdate_bytes_varchar set v = '' where id = 1;
select id, hex(v) as v_bytes,
       ts = '2000-01-01 00:00:00.000000' as ts_kept_fixed
from onupdate_bytes_varchar where id = 1;

update onupdate_bytes_varchar set v = 'a', ts = '2000-01-01 00:00:00.000000' where id = 1;
update onupdate_bytes_varchar set v = null where id = 1;
select id, coalesce(hex(v), '<null>') as v_bytes,
       ts > '2000-01-01 00:00:00.000000' as ts_refreshed,
       v is null as v_is_null
from onupdate_bytes_varchar where id = 1;

-- NULL-to-NULL is a byte no-op only when the sentinel is in control: seed
-- the fixed timestamp first so this preservation assertion can fail if the
-- identical assignment refreshes ts
update onupdate_bytes_varchar set v = null, ts = '2000-01-01 00:00:00.000000' where id = 1;
update onupdate_bytes_varchar set v = null where id = 1;
select id, coalesce(hex(v), '<null>') as v_bytes,
       ts = '2000-01-01 00:00:00.000000' as ts_kept_fixed,
       v is null as v_is_null
from onupdate_bytes_varchar where id = 1;

update onupdate_bytes_varchar set v = 'a' where id = 1;
select id, coalesce(hex(v), '<null>') as v_bytes,
       ts > '2000-01-01 00:00:00.000000' as ts_refreshed,
       v is null as v_is_null
from onupdate_bytes_varchar where id = 1;

-- explicitly assigned timestamp bypasses the automatic refresh decision:
-- seed a byte-changing companion first, so the statement proves the row
-- really moved while the self-assigned timestamp keeps its previous value
update onupdate_bytes_varchar set v = 'a', ts = '2000-01-01 00:00:00.000000' where id = 1;
update onupdate_bytes_varchar set v = 'A', ts = ts where id = 1;
select id, hex(v) as v_bytes,
       ts = '2000-01-01 00:00:00.000000' as ts_kept_self_assigned
from onupdate_bytes_varchar where id = 1;
update onupdate_bytes_varchar set ts = '2001-01-01 00:00:00.000000' where id = 1;
select id,
       ts = '2001-01-01 00:00:00.000000' as ts_kept_explicit_value,
       ts = '2000-01-01 00:00:00.000000' as ts_is_stale_auto_value,
       ts > '2001-01-01 00:00:00.000000' as ts_beats_explicit_value
from onupdate_bytes_varchar where id = 1;

-- genuinely changed numeric column refreshes even when the string column is byte-identical
update onupdate_bytes_varchar set v = 'a', ts = '2000-01-01 00:00:00.000000', n = 0 where id = 1;
update onupdate_bytes_varchar set v = 'a', n = n + 1 where id = 1;
select id, n,
       ts > '2000-01-01 00:00:00.000000' as ts_refreshed
from onupdate_bytes_varchar where id = 1;

drop table if exists onupdate_bytes_char;
create table onupdate_bytes_char(
  id int primary key,
  c char(8) collate utf8mb4_unicode_ci,
  ts timestamp(6) default current_timestamp(6) on update current_timestamp(6)
);
insert into onupdate_bytes_char(id, c, ts) values (1, 'a', '2000-01-01 00:00:00.000000');
update onupdate_bytes_char set c = 'A' where id = 1;
select id, hex(c) as c_bytes,
       ts > '2000-01-01 00:00:00.000000' as ts_refreshed
from onupdate_bytes_char where id = 1;
update onupdate_bytes_char set c = 'A', ts = '2000-01-01 00:00:00.000000' where id = 1;
update onupdate_bytes_char set c = 'A' where id = 1;
select id, hex(c) as c_bytes,
       ts = '2000-01-01 00:00:00.000000' as ts_kept_fixed
from onupdate_bytes_char where id = 1;
-- committed CHAR trailing-space handling follows the engine's stored representation
update onupdate_bytes_char set c = 'a', ts = '2000-01-01 00:00:00.000000' where id = 1;
update onupdate_bytes_char set c = 'a ' where id = 1;
select id, hex(c) as c_bytes,
       ts = '2000-01-01 00:00:00.000000' as ts_kept_fixed,
       ts > '2000-01-01 00:00:00.000000' as ts_refreshed
from onupdate_bytes_char where id = 1;

drop table if exists onupdate_bytes_text;
create table onupdate_bytes_text(
  id int primary key,
  t text collate utf8mb4_unicode_ci,
  ts timestamp(6) default current_timestamp(6) on update current_timestamp(6)
);
insert into onupdate_bytes_text(id, t, ts) values (1, 'a', '2000-01-01 00:00:00.000000');
update onupdate_bytes_text set t = 'A' where id = 1;
select id, hex(t) as t_bytes,
       ts > '2000-01-01 00:00:00.000000' as ts_refreshed
from onupdate_bytes_text where id = 1;
update onupdate_bytes_text set t = 'A', ts = '2000-01-01 00:00:00.000000' where id = 1;
update onupdate_bytes_text set t = 'A' where id = 1;
select id, hex(t) as t_bytes,
       ts = '2000-01-01 00:00:00.000000' as ts_kept_fixed
from onupdate_bytes_text where id = 1;
update onupdate_bytes_text set t = 'a', ts = '2000-01-01 00:00:00.000000' where id = 1;
update onupdate_bytes_text set t = 'a ' where id = 1;
select id, hex(t) as t_bytes,
       ts > '2000-01-01 00:00:00.000000' as ts_refreshed
from onupdate_bytes_text where id = 1;

-- binary collation control: byte comparison already holds there
drop table if exists onupdate_bytes_bin;
create table onupdate_bytes_bin(
  id int primary key,
  v varchar(32) collate utf8mb4_bin,
  ts timestamp(6) default current_timestamp(6) on update current_timestamp(6)
);
insert into onupdate_bytes_bin(id, v, ts) values (1, 'a', '2000-01-01 00:00:00.000000');
update onupdate_bytes_bin set v = 'A' where id = 1;
select id, hex(v) as v_bytes,
       ts > '2000-01-01 00:00:00.000000' as ts_refreshed
from onupdate_bytes_bin where id = 1;
update onupdate_bytes_bin set v = 'A', ts = '2000-01-01 00:00:00.000000' where id = 1;
update onupdate_bytes_bin set v = 'A' where id = 1;
select id, hex(v) as v_bytes,
       ts = '2000-01-01 00:00:00.000000' as ts_kept_fixed
from onupdate_bytes_bin where id = 1;

-- ODKU keeps its current behavior for byte changes and byte no-ops
drop table if exists onupdate_bytes_odku;
create table onupdate_bytes_odku(
  id int primary key,
  v varchar(32) collate utf8mb4_unicode_ci,
  ts timestamp(6) default current_timestamp(6) on update current_timestamp(6)
);
insert into onupdate_bytes_odku(id, v, ts) values (1, 'a', '2000-01-01 00:00:00.000000');
insert into onupdate_bytes_odku(id, v) values (1, 'A') on duplicate key update v = 'A';
select id, hex(v) as v_bytes,
       ts = '2000-01-01 00:00:00.000000' as ts_kept_fixed,
       ts > '2000-01-01 00:00:00.000000' as ts_refreshed
from onupdate_bytes_odku where id = 1;
-- byte-identical ODKU must keep the seeded timestamp: re-establish the
-- sentinel first so this preservation assertion can fail if the identical
-- assignment refreshes ts
update onupdate_bytes_odku set ts = '2000-01-01 00:00:00.000000' where id = 1;
insert into onupdate_bytes_odku(id, v) values (1, 'A') on duplicate key update v = 'A';
select id, hex(v) as v_bytes,
       ts = '2000-01-01 00:00:00.000000' as ts_kept_fixed,
       ts > '2000-01-01 00:00:00.000000' as ts_refreshed
from onupdate_bytes_odku where id = 1;

-- no automatic column: ordinary affected-row metadata keeps its historical
-- comparison after the automatic ON UPDATE fix (unchanged metadata control)
drop table if exists onupdate_bytes_noauto;
create table onupdate_bytes_noauto(
  id int primary key,
  v varchar(32) collate utf8mb4_unicode_ci
);
insert into onupdate_bytes_noauto(id, v) values (1, 'a');
update onupdate_bytes_noauto set v = 'A' where id = 1;
select row_count() as rc_noauto_collation_equal_byte_change;
select id, hex(v) as v_bytes from onupdate_bytes_noauto where id = 1;
update onupdate_bytes_noauto set v = 'b' where id = 1;
select row_count() as rc_noauto_byte_changed;
select id, hex(v) as v_bytes from onupdate_bytes_noauto where id = 1;

-- prepared execution parameterizes the byte-comparison guard
update onupdate_bytes_varchar set v = 'a', ts = '2000-01-01 00:00:00.000000' where id = 1;
prepare onupdate_bytes_stmt from
  'update onupdate_bytes_varchar set v = ? where id = 1';
set @onupdate_bytes_v = 'A';
execute onupdate_bytes_stmt using @onupdate_bytes_v;
select id, hex(v) as v_bytes,
       ts > '2000-01-01 00:00:00.000000' as ts_refreshed
from onupdate_bytes_varchar where id = 1;
update onupdate_bytes_varchar set v = 'a', ts = '2000-01-01 00:00:00.000000' where id = 1;
set @onupdate_bytes_v = 'a';
execute onupdate_bytes_stmt using @onupdate_bytes_v;
select id, hex(v) as v_bytes,
       ts = '2000-01-01 00:00:00.000000' as ts_kept_fixed
from onupdate_bytes_varchar where id = 1;
deallocate prepare onupdate_bytes_stmt;

-- rollback restores the previous committed image and timestamp
update onupdate_bytes_varchar set v = 'a', ts = '2000-01-01 00:00:00.000000' where id = 1;
begin;
update onupdate_bytes_varchar set v = 'A' where id = 1;
rollback;
select id, hex(v) as v_bytes,
       ts = '2000-01-01 00:00:00.000000' as ts_kept_fixed
from onupdate_bytes_varchar where id = 1;

-- late second-row error rolls back the whole statement including timestamps
drop table if exists onupdate_bytes_atomic;
create table onupdate_bytes_atomic(
  id int primary key,
  v varchar(32) collate utf8mb4_unicode_ci,
  w int not null,
  ts timestamp(6) default current_timestamp(6) on update current_timestamp(6)
);
insert into onupdate_bytes_atomic(id, v, w, ts) values
  (1, 'a', 0, '2000-01-01 00:00:00.000000'),
  (2, 'b', 0, '2000-01-01 00:00:00.000000');
update onupdate_bytes_atomic
set v = case id when 1 then 'A' else 'B' end,
    w = case id when 1 then 0 else null end;
select id, coalesce(w, -1) as w_or_minus1, hex(v) as v_bytes,
       ts = '2000-01-01 00:00:00.000000' as ts_kept_fixed
from onupdate_bytes_atomic order by id;

-- multi-target updates guard each target's automatic columns independently
drop table if exists onupdate_bytes_child;
create table onupdate_bytes_child(
  id int primary key,
  pid int,
  x varchar(8) collate utf8mb4_unicode_ci,
  ts2 timestamp(6) default current_timestamp(6) on update current_timestamp(6)
);
insert into onupdate_bytes_child(id, pid, x, ts2)
values (10, 1, 'x', '2000-01-01 00:00:00.000000');
update onupdate_bytes_varchar v
join onupdate_bytes_child c on v.id = c.pid
set v.v = 'A', c.x = 'X';
select v.id, hex(v.v) as v_bytes,
       v.ts > '2000-01-01 00:00:00.000000' as parent_refreshed,
       hex(c.x) as x_bytes,
       c.ts2 > '2000-01-01 00:00:00.000000' as child_refreshed
from onupdate_bytes_varchar v
join onupdate_bytes_child c on v.id = c.pid;

-- only the child is assigned: the parent's automatic timestamp stays fixed
update onupdate_bytes_varchar v join onupdate_bytes_child c on v.id = c.pid
set v.v = 'a', v.ts = '2000-01-01 00:00:00.000000',
    c.x = 'x', c.ts2 = '2000-01-01 00:00:00.000000';
update onupdate_bytes_varchar v join onupdate_bytes_child c on v.id = c.pid
set c.x = 'X';
select v.id, hex(v.v) as v_bytes,
       v.ts = '2000-01-01 00:00:00.000000' as parent_kept_fixed,
       hex(c.x) as x_bytes,
       c.ts2 > '2000-01-01 00:00:00.000000' as child_refreshed
from onupdate_bytes_varchar v
join onupdate_bytes_child c on v.id = c.pid;

-- IGNORE keeps the row and its automatic timestamp when the assignment is dropped
drop table if exists onupdate_bytes_ignore;
create table onupdate_bytes_ignore(
  id int primary key,
  v varchar(32) collate utf8mb4_unicode_ci not null,
  ts timestamp(6) default current_timestamp(6) on update current_timestamp(6)
);
insert into onupdate_bytes_ignore(id, v, ts) values (1, 'a', '2000-01-01 00:00:00.000000');
update ignore onupdate_bytes_ignore set v = null where id = 1;
select id, hex(v) as v_bytes,
       ts = '2000-01-01 00:00:00.000000' as ts_kept_fixed
from onupdate_bytes_ignore where id = 1;

drop table if exists onupdate_bytes_varchar;
drop table if exists onupdate_bytes_char;
drop table if exists onupdate_bytes_text;
drop table if exists onupdate_bytes_bin;
drop table if exists onupdate_bytes_odku;
drop table if exists onupdate_bytes_noauto;
drop table if exists onupdate_bytes_atomic;
drop table if exists onupdate_bytes_child;
drop table if exists onupdate_bytes_ignore;
