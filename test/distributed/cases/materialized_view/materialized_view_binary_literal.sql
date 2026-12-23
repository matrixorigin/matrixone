drop database if exists mv_binary_literal;
create database mv_binary_literal;
use mv_binary_literal;

create table src(id int primary key, k varbinary(20));
insert into src values (1, _binary 'z');

-- FORCE must use COMPLETE when the projection and group have different
-- binary literals. The matching-literal view remains eligible for FAST.
create materialized view different_literal refresh force on change as
select _binary 'A' label, count(k) n from src group by _binary 'a';
create materialized view same_literal refresh fast on change as
select _binary 'A' label, count(k) n from src group by _binary 'A';

-- @wait_expect(2, 30)
select count(*)=1 and hex(min(label))='41' and min(n)=1 as different_initial from different_literal;
-- @wait_expect(2, 30)
select count(*)=1 and hex(min(label))='41' and min(n)=1 as same_initial from same_literal;

delete from src where id=1;
-- @wait_expect(2, 30)
select count(*)=0 as different_empty from different_literal;
-- @wait_expect(2, 30)
select count(*)=0 as same_empty from same_literal;

-- Recreate the group after the earlier state was removed. FAST must never
-- substitute the grouping literal 'a' for the projected literal 'A'.
insert into src values (2, _binary 'q');
-- @wait_expect(2, 30)
select count(*)=1 and hex(min(label))='41' and min(n)=1 as different_recreated from different_literal;
-- @wait_expect(2, 30)
select count(*)=1 and hex(min(label))='41' and min(n)=1 as same_recreated from same_literal;

-- A stored refresh query must retain the binary introducer on hexadecimal
-- literals. Bare hexadecimal literals remain numeric after the same round trip.
create table hex_src(id int primary key);
insert into hex_src values (1);
create materialized view binary_hex refresh complete on demand as
select id, inet_ntoa(_binary 0x31) ip from hex_src;
create materialized view numeric_hex refresh complete on demand as
select id, inet_ntoa(0x31) ip from hex_src;
refresh materialized view binary_hex;
refresh materialized view numeric_hex;
select count(*)=1 and sum(b.ip=inet_ntoa(_binary 0x31))=1 and min(b.ip)='0.0.0.1' as binary_hex_initial
from binary_hex b join hex_src s on b.id=s.id;
select count(*)=1 and sum(n.ip=inet_ntoa(0x31))=1 and min(n.ip)='0.0.0.49' as numeric_hex_initial
from numeric_hex n join hex_src s on n.id=s.id;
insert into hex_src values (2);
refresh materialized view binary_hex;
refresh materialized view numeric_hex;
select count(*)=2 and sum(b.ip=inet_ntoa(_binary 0x31))=2 as binary_hex_refreshed
from binary_hex b join hex_src s on b.id=s.id;
select count(*)=2 and sum(n.ip=inet_ntoa(0x31))=2 as numeric_hex_refreshed
from numeric_hex n join hex_src s on n.id=s.id;

-- Public DDL is replayed in its creation sql_mode. A backslash in a quoted
-- binary literal must keep its bytes through SHOW CREATE replay and refresh.
set sql_mode = 'NO_BACKSLASH_ESCAPES';
create materialized view backslash_binary refresh complete on demand as
select id, _binary 'A\B' marker from hex_src;
refresh materialized view backslash_binary;
select count(*)=2 and min(hex(marker))='415C42' and max(hex(marker))='415C42' as backslash_initial from backslash_binary;
show create view backslash_binary;
-- Replay the DDL returned above in the same sql_mode.
create materialized view `backslash_binary_replay` refresh complete on demand as select `id`, _binary 0x415c42 as `marker` from `mv_binary_literal`.`hex_src`;
refresh materialized view backslash_binary_replay;
select count(*)=2 and min(hex(marker))='415C42' and max(hex(marker))='415C42' as backslash_replayed from backslash_binary_replay;
set sql_mode = default;
insert into hex_src values (3);
refresh materialized view backslash_binary;
refresh materialized view backslash_binary_replay;
select count(*)=3 and min(hex(marker))='415C42' and max(hex(marker))='415C42' as backslash_refreshed from backslash_binary;
select count(*)=3 and min(hex(marker))='415C42' and max(hex(marker))='415C42' as backslash_replay_refreshed from backslash_binary_replay;
drop materialized view backslash_binary_replay;
drop materialized view backslash_binary;

-- Public DDL formats equal binary literals identically. A FAST DISTINCT view
-- must replay with one output per projection and keep maintaining both.
create materialized view distinct_literals refresh fast on change as
select distinct id k, _binary 'A' x, _binary 0x41 y from hex_src;
-- @wait_expect(2, 30)
select count(*)=3 and min(hex(x))='41' and min(hex(y))='41' as distinct_initial from distinct_literals;
show create view distinct_literals;
create materialized view `distinct_literals_replay` refresh fast on change as select distinct `id` as `k`, _binary 0x41 as `x`, _binary 0x41 as `y` from `mv_binary_literal`.`hex_src`;
-- @wait_expect(2, 30)
select count(*)=3 and min(hex(x))='41' and min(hex(y))='41' as distinct_replay_initial from distinct_literals_replay;
insert into hex_src values (4);
-- @wait_expect(2, 30)
select count(*)=4 and max(hex(x))='41' and max(hex(y))='41' as distinct_maintained from distinct_literals;
-- @wait_expect(2, 30)
select count(*)=4 and max(hex(x))='41' and max(hex(y))='41' as distinct_replay_maintained from distinct_literals_replay;
drop materialized view distinct_literals_replay;
drop materialized view distinct_literals;

-- Ordinary GROUP BY must also bind equivalent literals to separate groups
-- after public DDL replay.
create materialized view grouped_literals refresh fast on change as
select id k, _binary 'A' x, _binary 0x41 y, count(*) n from hex_src group by id, _binary 'A', _binary 0x41;
-- @wait_expect(2, 30)
select count(*)=4 and min(hex(x))='41' and min(hex(y))='41' and sum(n)=4 as grouped_initial from grouped_literals;
show create view grouped_literals;
create materialized view `grouped_literals_replay` refresh fast on change as select `id` as `k`, _binary 0x41 as `x`, _binary 0x41 as `y`, count(*) as `n` from `mv_binary_literal`.`hex_src` group by `id`, _binary 0x41, _binary 0x41;
-- @wait_expect(2, 30)
select count(*)=4 and min(hex(x))='41' and min(hex(y))='41' and sum(n)=4 as grouped_replay_initial from grouped_literals_replay;
insert into hex_src values (5);
-- @wait_expect(2, 30)
select count(*)=5 and sum(n)=5 as grouped_maintained from grouped_literals;
-- @wait_expect(2, 30)
select count(*)=5 and sum(n)=5 as grouped_replay_maintained from grouped_literals_replay;
drop materialized view grouped_literals_replay;
drop materialized view grouped_literals;

-- UNION ALL branches share one state layout. Mixing equivalent and distinct
-- literals must still replay and maintain both branches.
create materialized view union_literals refresh fast on change as
select id k, _binary 'A' x, _binary 0x41 y, count(*) n from hex_src group by id, _binary 0x41, _binary 'A'
union all
select id k, _binary 'A' x, _binary 0x42 y, count(*) n from hex_src group by id, _binary 0x42, _binary 'A';
-- @wait_expect(2, 30)
select count(*)=10 and sum(hex(y)='41')=5 and sum(hex(y)='42')=5 and sum(n)=10 as union_initial from union_literals;
show create view union_literals;
create materialized view `union_literals_replay` refresh fast on change as select `id` as `k`, _binary 0x41 as `x`, _binary 0x41 as `y`, count(*) as `n` from `mv_binary_literal`.`hex_src` group by `id`, _binary 0x41, _binary 0x41 union all select `id` as `k`, _binary 0x41 as `x`, _binary 0x42 as `y`, count(*) as `n` from `mv_binary_literal`.`hex_src` group by `id`, _binary 0x42, _binary 0x41;
-- @wait_expect(2, 30)
select count(*)=10 and sum(hex(y)='41')=5 and sum(hex(y)='42')=5 and sum(n)=10 as union_replay_initial from union_literals_replay;
insert into hex_src values (6);
-- @wait_expect(2, 30)
select count(*)=12 and sum(n)=12 as union_maintained from union_literals;
-- @wait_expect(2, 30)
select count(*)=12 and sum(n)=12 as union_replay_maintained from union_literals_replay;
drop materialized view union_literals_replay;
drop materialized view union_literals;

drop materialized view binary_hex;
drop materialized view numeric_hex;
drop materialized view different_literal;
drop materialized view same_literal;
drop database mv_binary_literal;
