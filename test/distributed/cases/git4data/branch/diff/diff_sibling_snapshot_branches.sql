-- Two branches of one table taken at different snapshots are siblings whose
-- forks differ. Every ancestor write between the two forks belongs to the
-- later branch, including deletes and updates of rows the earlier branch
-- still holds (issue #32968 class; branch based CDC diffs exactly this way).
drop snapshot if exists diff_sibling_sp1;
drop snapshot if exists diff_sibling_sp2;
drop database if exists test_diff_sibling_snapshot;
create database test_diff_sibling_snapshot;
use test_diff_sibling_snapshot;
create table events(id bigint primary key, note text, version int not null);
insert into events values (1,'one',1),(2,'two',1),(3,'three',1);
create snapshot diff_sibling_sp1 for database test_diff_sibling_snapshot;
begin;
insert into events values (4,'four',2);
update events set note = 'two-updated', version = 2 where id = 2;
delete from events where id = 1;
commit;
create snapshot diff_sibling_sp2 for database test_diff_sibling_snapshot;
data branch create table prev from events{snapshot='diff_sibling_sp1'};
data branch create table now from events{snapshot='diff_sibling_sp2'};
select * from prev order by id;
select * from now order by id;
data branch diff now against prev;
data branch diff prev against now;
data branch diff now against prev output summary;
-- Applying the diff to a copy of the earlier branch reproduces the later one.
data branch create table replica from prev;
data branch merge now into replica when conflict accept;
select * from replica order by id;
data branch diff replica against now;
drop snapshot diff_sibling_sp1;
drop snapshot diff_sibling_sp2;
drop database test_diff_sibling_snapshot;
