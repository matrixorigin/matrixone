-- One list, no distance ties: the generator fixes the exact order independently of IVF.
drop database if exists ivf_pre_keys;
create database ivf_pre_keys;
use ivf_pre_keys;
set @old_zone = @@session.time_zone;
set @old_pre = @@session.enable_vector_prefilter_by_default;
set @old_probe = @@session.probe_limit;
set time_zone = '+00:00';
set enable_vector_prefilter_by_default = 1;
set probe_limit = 1;
create table tskeys(id timestamp(6) primary key, seq int, v vecf32(2));
insert into tskeys
select timestampadd(microsecond, result, cast('2024-02-01 00:00:00' as datetime(6))),
result, cast(concat('[',result,',0]') as vecf32(2)) from generate_series(1,200) g;
create index vt using ivfflat on tskeys(v) lists=1 op_type 'vector_l2_ops';
create table dkeys(id decimal(28,6) primary key, seq int, v vecf32(2));
insert into dkeys select cast('123456789012345678.123456' as decimal(28,6)) + seq, seq, v from tskeys;
create index vd using ivfflat on dkeys(v) lists=1 op_type 'vector_l2_ops';
create table bigkeys(id decimal(65,0) primary key, seq int, v vecf32(2));
insert into bigkeys select cast(concat('123456789012345678901234567890123456789012345678901234567890',lpad(seq,4,'0')) as decimal(65,0)), seq, v from tskeys;
create index vb using ivfflat on bigkeys(v) lists=1 op_type 'vector_l2_ops';
create table yearkeys(id year primary key, seq int, v vecf32(2));
insert into yearkeys select 1900+seq, seq, v from tskeys;
create index vy using ivfflat on yearkeys(v) lists=1 op_type 'vector_l2_ops';
create table sink(seq int);
set time_zone = '+08:00';
start transaction;
insert into sink select seq from tskeys where seq>40 order by l2_distance(v,'[0,0]') limit 10;
select seq from sink order by seq;
select seq from dkeys where seq>100 order by l2_distance(v,'[0,0]') limit 3;
select seq from dkeys where seq>99 order by l2_distance(v,'[0,0]') limit 3;
select seq from bigkeys where seq>40 order by l2_distance(v,'[0,0]') limit 3;
select seq from yearkeys where seq>40 order by l2_distance(v,'[0,0]') limit 3;
select seq from tskeys where seq>40 and abs(l2_distance(v,'[0,0]')-180)<3
order by l2_distance(v,'[0,0]') limit 3 by rank with option 'mode=pre';
select seq from tskeys where l2_distance(v,'[0,0]')>150 and seq>40
order by l2_distance(v,'[0,0]') limit 3 by rank with option 'mode=pre';
rollback;
-- Fifty rows always qualify. Materialize the ranked page so the IVF plan runs.
start transaction;
insert into sink select seq from tskeys where seq > 150 or rand() < 0.5
order by l2_distance(v,'[0,0]') limit 32 offset 7 by rank with option 'mode=pre';
select count(*) as page_size from sink;
rollback;
-- Both extremes must survive the internal PK predicate. Check committed rows from a new session.
create table fpkeys(id double primary key, seq int, v vecf32(2));
insert into fpkeys select cast(concat(seq,'e-80') as double), seq, v from tskeys;
insert into fpkeys select cast(concat('-',seq,'e90') as double), -seq, v from tskeys;
-- Both PKs below display as NaN. Only the second is eligible for the later insert-select.
insert into fpkeys values (serial_extract(x'21fff8000000000001',0 as double),-201,'[0,0]'),
(serial_extract(x'21fff8000000000002',0 as double),-202,'[0.5,0]');
create index vf using ivfflat on fpkeys(v) lists=1 op_type 'vector_l2_ops';
-- Persist the base table: a page made entirely of NaN keys must survive join-back pruning.
select mo_ctl('dn','flush','ivf_pre_keys.fpkeys') like '%"OK"%' as flushed;
select seq from fpkeys where seq < -200 order by l2_distance(v,'[0,0]') limit 2;
select seq from fpkeys where seq between -171 and -1 order by l2_distance(v,'[0,0]') limit 3;
start transaction;
insert into sink select seq from fpkeys where seq between 1 and 171 order by l2_distance(v,'[0,0]') limit 10;
insert into sink select seq from fpkeys where seq=-202 or seq=1 order by l2_distance(v,'[0,0]') limit 1;
commit;
-- @session:id=1{
select seq from ivf_pre_keys.sink order by seq;
-- @session}
-- A non-covering secondary index supplies a second PK filter. Retain the matching
-- NaN row without admitting the other NaN or finite rows from the same block.
create table backfill_keys(id double primary key, seq int, v vecf32(2), note varchar(24), unique index sq(seq));
insert into backfill_keys select id,seq,v,concat('doc:',seq) from fpkeys;
create index vbf using ivfflat on backfill_keys(v) lists=1 op_type 'vector_l2_ops';
select mo_ctl('dn','flush','ivf_pre_keys.backfill_keys') like '%"OK"%' as flushed;
create table backfill_sink(seq int,note varchar(24));
start transaction;
insert into backfill_sink select seq,note from backfill_keys where seq=-202 order by l2_distance(v,'[0,0]') limit 1;
commit;
-- @session:id=1{
select seq,note from ivf_pre_keys.backfill_sink order by seq;
-- @session}
select seq,note from backfill_keys where seq in (-202,1) order by seq;
select count(*) as absent_rows from backfill_keys where seq=-999;
-- Replay typed keys rather than FLOAT literals: constant conversion would quiet the signaling NaN.
create table float_src(raw varbinary(5), seq int, v vecf32(2));
insert into float_src values (x'20ff800001',-1,'[0,0]'),(x'20ffc00001',1,'[3,0]'),(x'20bf800000',2,'[1,0]');
create table scaled_keys(id float(12,4) primary key, seq int, v vecf32(2));
insert into scaled_keys select serial_extract(cast(raw as varchar(5)),0 as float(12,4)),seq,v from float_src;
select seq,hex(serial(id)) as stored_key from scaled_keys order by seq;
create index vs using ivfflat on scaled_keys(v) lists=1 op_type 'vector_l2_ops';
create table scaled_result(seq int, distance int);
insert into scaled_result select seq,l2_distance(v,'[0,0]') from scaled_keys where seq>=1 order by l2_distance(v,'[0,0]') limit 1;
-- @session:id=1{
select seq,distance from ivf_pre_keys.scaled_result;
-- @session}
-- More than one key chunk. The closest keys are excluded and row 8290 has no distance.
create table bkeys(id varbinary(16) primary key, seq int, tag varchar(8), v vecf32(2));
insert into bkeys
select concat(unhex('00275C80FF'),cast(result as char)), result, if(result%2=0,null,'odd'),
if(result=8290,null,cast(concat('[',result,',0]') as vecf32(2))) from generate_series(1,8300) g;
create index vx using ivfflat on bkeys(v) lists=4 op_type 'vector_l2_ops' include(tag);
select concat(seq,':',left(hex(id),10),':',coalesce(tag,'-')) as page_row
from bkeys where seq between 100 and 8292
order by l2_distance(v,'[8400,0]') limit 4 offset 7 by rank with option 'mode=pre';
select count(*) as rows_found from (
select seq from bkeys where seq<0 order by l2_distance(v,'[8400,0]') limit 4 by rank with option 'mode=pre'
) as p;
-- A NULL in another row of a multi-chunk PRE domain must preserve the score
-- for identical VECF64 entries, including at a float32 rounding boundary.
create table f64keys(id varchar(16) primary key, seq int, v vecf64(2));
insert into f64keys select lpad(result,10,'0'), result, if(result=3,null,cast('[1.00000005,0]' as vecf64(2))) from generate_series(1,8300) g;
create index f64idx using ivfflat on f64keys(v) lists=1 op_type 'vector_l2_ops';
create table f64_scores(d double);
insert into f64_scores select l2_distance(v,'[0,0]') from f64keys where seq=1
order by l2_distance(v,'[0,0]') limit 1 by rank with option 'mode=pre';
insert into f64_scores select l2_distance(v,'[0,0]') from f64keys where seq>0
order by l2_distance(v,'[0,0]') limit 1 by rank with option 'mode=pre';
select count(d) as rows_found, count(distinct d) as distinct_scores from f64_scores;
set time_zone = @old_zone;
set enable_vector_prefilter_by_default = @old_pre;
set probe_limit = @old_probe;
drop database ivf_pre_keys;
