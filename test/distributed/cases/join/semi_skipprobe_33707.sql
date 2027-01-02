-- #33707: exact primary-key IN filtering makes SEMI output a direct probe projection.
drop database if exists semi_skipprobe_33707;
create database semi_skipprobe_33707;
use semi_skipprobe_33707;
create table sp_probe(k bigint primary key, payload varchar(256) not null);
create table sp_build(k bigint primary key);
insert into sp_probe select result, repeat('x', 256) from generate_series(1, 128) g;
insert into sp_build select result from generate_series(1, 8) g;
analyze table sp_probe;
analyze table sp_build;
set max_dop = 1;

-- The join and the no-join control must agree exactly.
SELECT COUNT(*),SUM(q.k),SUM(LENGTH(q.payload)) FROM (
  SELECT p.k,p.payload FROM sp_probe p
  WHERE p.k IN (SELECT b.k FROM sp_build b)
) q;
SELECT COUNT(*),SUM(q.k),SUM(LENGTH(q.payload)) FROM (
  SELECT p.k,p.payload FROM sp_probe p WHERE p.k<=8
) q;

-- Reordered and repeated identity columns remain correct through downstream projection.
select q.k, length(q.payload), q.k from (
  select p.k, p.payload from sp_probe p
  where p.k in (select b.k from sp_build b)
) q order by q.k;

drop database semi_skipprobe_33707;
set max_dop = default;
