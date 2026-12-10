-- #33582: the identity of an already-qualified row is not SQL float equality.
-- Probe every configured list to give this fixture an exact, tie-free oracle.
drop database if exists ivf_pre_physical_pk;
create database ivf_pre_physical_pk;
use ivf_pre_physical_pk;
set probe_limit=4;
create table sink(seq int);
create table docs(id float primary key, seq int, v vecf32(2));
insert into docs select result,result,cast(concat('[',result,',0]') as vecf32(2)) from generate_series(1,340) g;
insert into docs values(serial_extract(x'20ffc00001',0 as float),0,'[0,0]'),(serial_extract(x'20ffc00002',0 as float),-1,'[0,1]'),(341,-2,null);
create index ix using ivfflat on docs(v) lists=4 op_type 'vector_l2_ops';
-- @regex("Vector Index Scan on ix", true)
explain select seq from docs where seq<=0 order by l2_distance(v,'[0,0]') limit 3 by rank with option 'mode=pre';
select seq from docs where seq<=0 order by l2_distance(v,'[0,0]') limit 3 by rank with option 'mode=pre';
select mo_ctl('dn','flush','ivf_pre_physical_pk.docs') is not null as flushed;
select seq from docs where seq=0 order by l2_distance(v,'[0,0]') limit 1 by rank with option 'mode=pre';
select seq from docs where seq=0 order by l2_distance(v,'[0,0]') limit 1 by rank with option 'mode=force';
begin;
insert into sink select seq from docs where seq<=0 order by l2_distance(v,'[0,0]') limit 3 by rank with option 'mode=pre';
commit;
select seq from sink order by seq;
truncate table sink;
drop table docs;
create table docs(id double primary key, seq int, v vecf32(2));
insert into docs select result,result,cast(concat('[',result,',0]') as vecf32(2)) from generate_series(1,340) g;
insert into docs values(serial_extract(x'21fff8000000000001',0 as double),0,'[0,0]'),(serial_extract(x'21fff8000000000002',0 as double),-1,'[0,1]'),(341,-2,null);
create index ix using ivfflat on docs(v) lists=4 op_type 'vector_l2_ops';
-- @regex("Vector Index Scan on ix", true)
explain select seq from docs where seq<=0 order by l2_distance(v,'[0,0]') limit 3 by rank with option 'mode=pre';
select seq from docs where seq<=0 order by l2_distance(v,'[0,0]') limit 3 by rank with option 'mode=pre';
select mo_ctl('dn','flush','ivf_pre_physical_pk.docs') is not null as flushed;
select seq from docs where seq=0 order by l2_distance(v,'[0,0]') limit 1 by rank with option 'mode=pre';
select seq from docs where seq=0 order by l2_distance(v,'[0,0]') limit 1 by rank with option 'mode=force';
begin;
insert into sink select seq from docs where seq<=0 order by l2_distance(v,'[0,0]') limit 3 by rank with option 'mode=pre';
commit;
select seq from sink order by seq;
truncate table sink;
drop table docs;
drop database ivf_pre_physical_pk;
