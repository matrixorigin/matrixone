-- A source-qualified L2 boundary must survive the reader Top-K.
drop database if exists ivf_pre_l2_rounding;
create database ivf_pre_l2_rounding;
use ivf_pre_l2_rounding;
create table small(id int primary key, g int, v vecf32(2), key ig(g));
insert into small select result,1,if(result=1,'[0,0]','[1,1]') from generate_series(1,151) gs;
create index iv2 using ivfflat on small(v) lists=1 op_type 'vector_l2_ops' quantization 'float32';
set @l2_entries=(select index_table_name from mo_catalog.mo_indexes where name='iv2' and algo_table_type='entries' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase=database() and relname='small'));
select mo_ctl('dn','flush','ivf_pre_l2_rounding.small') like '%"OK"%' as flushed;
select mo_ctl('dn','flush',concat('ivf_pre_l2_rounding.',@l2_entries)) like '%"OK"%' as flushed;
select if(id=1,1,2) as page_value from small where g=1 and id>0 and l2_distance(v,'[0,0]')<=1.41421355 order by l2_distance(v,'[0,0]') limit 10 by rank with option 'mode=pre';
select if(id=1,1,2) as page_value from small where g=1 and id>0 and l2_distance(v,'[0,0]')<1.41421355 order by l2_distance(v,'[0,0]') limit 10 by rank with option 'mode=pre';
select if(id=1,1,2) as page_value from small where g=1 and id>0 and l2_distance(v,'[0,0]')<1.4142135381698608 order by l2_distance(v,'[0,0]') limit 10 by rank with option 'mode=pre';
-- All 129 components of row 146 contribute to a squared distance of 132.
-- Its public float32 L2 rounds down. The page starts after 235 unique nearer rows.
create table wide(id bigint primary key, g int, v vecf32(129), key ig(g));
insert into wide select 1000+result,7,cast(concat('[',repeat('0,',128),result/1000,']') as vecf32(129)) from generate_series(1,235) gs;
insert into wide select id,7,cast(concat('[',repeat('0,',128),last_coord,']') as vecf32(129)) from (select 14 as id,1 as last_coord union all select 419,2 union all select 257,3) n;
insert into wide values (146,7,cast(concat('[',repeat('1,',128),'2]') as vecf32(129)));
create index iv129 using ivfflat on wide(v) lists=1 op_type 'vector_l2_ops' quantization 'float32';
set @l2_entries=(select index_table_name from mo_catalog.mo_indexes where name='iv129' and algo_table_type='entries' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase=database() and relname='wide'));
select mo_ctl('dn','flush','ivf_pre_l2_rounding.wide') like '%"OK"%' as flushed;
select mo_ctl('dn','flush',concat('ivf_pre_l2_rounding.',@l2_entries)) like '%"OK"%' as flushed;
create table inclusive_page(id int primary key);
create table strict_page(id int primary key);
begin;
insert into inclusive_page select id from wide where g=7 and id>0 and l2_distance(v,cast(concat('[',repeat('0,',128),'0]') as vecf32(129)))<=cast('11.48912525177002' as double) order by l2_distance(v,cast(concat('[',repeat('0,',128),'0]') as vecf32(129))) limit 9 offset 235 by rank with option 'mode=pre';
insert into strict_page select id from wide where g in (7,19) and l2_distance(v,cast(concat('[',repeat('0,',128),'0]') as vecf32(129)))<cast('11.48912525177002' as double) order by l2_distance(v,cast(concat('[',repeat('0,',128),'0]') as vecf32(129))) limit 9 offset 235 by rank with option 'mode=pre';
commit;
-- @session:id=1{
select id from ivf_pre_l2_rounding.inclusive_page order by id;
select id from ivf_pre_l2_rounding.strict_page order by id;
-- @session}
drop database ivf_pre_l2_rounding;
