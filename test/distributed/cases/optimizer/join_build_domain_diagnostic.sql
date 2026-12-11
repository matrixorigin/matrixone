-- A join whose ON clause owns a diagnostic reports it once its probe has
-- input, even when no key matches. The build is unique and over the exact IN
-- limit, and no probe key is in it, so a join-build domain would reject every
-- probe row: the join must not take one, and the warning must still be raised.
-- The same join without the diagnostic is the control.
drop database if exists join_domain_diagnostic_bvt;
create database join_domain_diagnostic_bvt;
use join_domain_diagnostic_bvt;
set @join_domain_diagnostic_saved_mode=@@session.sql_mode;
create table b (k int primary key, v time);
create table a (id int primary key, k int, v time);
insert into b select result, '00:00:02' from generate_series(1, 500000) g;
insert into a select result, 10000000 + result, '00:00:01' from generate_series(1, 5000000) g;
-- Keep the row counts and NDVs independent of flush timing.
-- @ignore:7,8,10
analyze table a(id, k, v) fullscan;
-- @ignore:7,8,10
analyze table b(k, v) fullscan;
set sql_mode = '';
select count(*) from a join b on a.k = b.k and a.v > time('900:00:00');
show count(*) warnings;
show warnings;
select count(*) from a join b on a.k = b.k;
show count(*) warnings;
set sql_mode = @join_domain_diagnostic_saved_mode;
drop database join_domain_diagnostic_bvt;
