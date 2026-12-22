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

drop materialized view binary_hex;
drop materialized view numeric_hex;
drop materialized view different_literal;
drop materialized view same_literal;
drop database mv_binary_literal;
