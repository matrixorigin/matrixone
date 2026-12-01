drop database if exists ivf_sql_topk_semantics;
create database ivf_sql_topk_semantics;
use ivf_sql_topk_semantics;

set @saved_ivf = @@experimental_ivf_index;
set @saved_pre = @@enable_vector_prefilter_by_default;
set @saved_auto = @@enable_vector_auto_mode_by_default;
set @saved_probe = @@probe_limit;
set session experimental_ivf_index = 1;
set session enable_vector_prefilter_by_default = 0;
set session enable_vector_auto_mode_by_default = 0;
set session probe_limit = 1;

-- #33586: an unhinted SQL Top-K must include the document awaiting an embedding.
create table docs (id bigint primary key, visible int, v vecf32(2));
insert into docs values (1,1,'[1,0]'),(2,1,null),(3,1,'[3,0]'),(4,0,'[0.5,0]');
select id from docs where visible=1 order by l2_distance(v,'[0,0]') limit 2;
create index docs_ivf using ivfflat on docs(v) lists=1 op_type 'vector_l2_ops';
select id from docs where visible=1 order by l2_distance(v,'[0,0]') limit 2;
select id from docs where visible=1 and v is null order by l2_distance(v,'[0,0]') limit 2;
select id from docs where visible=1 order by l2_distance(v,'[0,0]') limit 3;
select id from docs where visible=1 order by l2_distance(v,'[0,0]') limit 2 offset 1;
-- DESC defaults to NULLs last. The last row is still required when only two vectors exist.
select id from docs where visible=1 order by l2_distance(v,'[0,0]') desc limit 3;

-- Excluding NULL vectors explicitly makes indexed search safe, including explicit PRE.
-- @regex("Vector Index Scan",true)
explain select id from docs where visible=1 and v is not null order by l2_distance(v,'[0,0]') limit 2;
select id from docs where visible=1 and v is not null order by l2_distance(v,'[0,0]') limit 2;
-- @regex("Vector Index Scan",true)
explain select id from docs where visible=1 and v is not null order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=pre';
select id from docs where visible=1 and v is not null order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=pre';

create table saved_docs (id bigint);
begin;
insert into saved_docs select id from docs where visible=1 order by l2_distance(v,'[0,0]') limit 2;
commit;

-- #33587: non-NULL vectors isolate floating primary-key identity from #33586.
-- The two stored zero encodings have distinct business payloads and distances.
-- Default SQL must qualify the full business domain before limiting it.
insert into docs select result,0,'[0.25,0]' from generate_series(5,28) g;
create table filtered_page(id bigint);
insert into filtered_page select id from docs where visible=1 order by l2_distance(v,'[0,0]') limit 4;
create table bound_page(id bigint, score double);
prepare save_bound from insert into bound_page select id,l2_distance(v,cast(? as vecf32(2))) d from docs where id<=3 order by d limit 4;
set @q='[0,0]';
execute save_bound using @q;
set @q=null;
execute save_bound using @q;
set @q='[0,0]';
execute save_bound using @q;
deallocate prepare save_bound;

-- An ordinary scalar query must qualify the residual business predicate before Top-K.
create table scalar_targets(id int primary key, q vecf32(2));
insert into scalar_targets values (1,'[0,0]'),(2,null);
create table scalar_docs(id bigint primary key, visible int, covered int, v vecf32(2) not null);
insert into scalar_docs select result, if(result=2 or result>=245,1,0), 0, cast(concat('[',result,',0]') as vecf32(2)) from generate_series(1,256) g;
select id from scalar_docs where visible=1 order by l2_distance(v,(select q from scalar_targets where id=1)) limit 20;
create index scalar_docs_ivf using ivfflat on scalar_docs(v) lists=1 op_type 'vector_l2_ops' include(covered);
select id from scalar_docs where visible=1 order by l2_distance(v,(select q from scalar_targets where id=1)) limit 20;
-- Reuse the nullable fixture: both eligible embeddings and the NULL vector qualify.
select id from docs where visible=1 order by l2_distance(v,(select q from scalar_targets where id=1)) limit 4;
-- A NULL scalar and an empty scalar source both yield NULL scores, not an empty result.
select id, l2_distance(v,(select q from scalar_targets where id=2)) is null as null_score from docs where visible=1 order by l2_distance(v,(select q from scalar_targets where id=2)) limit 4;
select id, l2_distance(v,(select q from scalar_targets where id=99)) is null as null_score from docs where visible=1 order by l2_distance(v,(select q from scalar_targets where id=99)) limit 4;
select id from docs where visible=1 order by l2_distance(v,(select q from scalar_targets where id<=2)) limit 4;

create table scalar_page(id bigint);
begin;
insert into scalar_page select id from scalar_docs where visible=1 order by l2_distance(v,(select q from scalar_targets where id=1)) limit 20;
commit;
-- @session:id=1{
select id from ivf_sql_topk_semantics.filtered_page order by id;
select id, count(*) as n, count(score) as scored from ivf_sql_topk_semantics.bound_page group by id order by id;
select id from ivf_sql_topk_semantics.scalar_page order by id;
-- @session}
set session enable_vector_prefilter_by_default = 1;
select id from docs where visible=1 order by l2_distance(v,'[0,0]') limit 2;

create table events_f64 (id double primary key, seq int, v vecf32(2) not null);
insert into events_f64 values (cast('0.0' as double),0,'[0.125,0]'),(cast('-0.0' as double),-1,'[0.225,0]'),(1,1,'[1,0]'),(2,2,'[2,0]');
select seq, hex(serial(id)) as pk_bits from events_f64 where seq<=0 order by seq;
create index events_f64_ivf using ivfflat on events_f64(v) lists=1 op_type 'vector_l2_ops';
select seq from events_f64 where seq>=0 order by l2_distance(v,'[0,0]') limit 2;
select seq from events_f64 where seq>=0 order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=pre';
select seq, hex(serial(id)) as pk_bits from events_f64 where seq>=-1 order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=pre';
create table saved_f64 (seq int);
begin;
insert into saved_f64 select seq from events_f64 where seq>=0 order by l2_distance(v,'[0,0]') limit 2;
commit;

create table events_f32 (id float primary key, seq int, v vecf32(2) not null);
insert into events_f32 values (cast('0.0' as float),0,'[0.125,0]'),(cast('-0.0' as float),-1,'[0.225,0]'),(1,1,'[1,0]'),(2,2,'[2,0]');
select seq, hex(serial(id)) as pk_bits from events_f32 where seq<=0 order by seq;
create index events_f32_ivf using ivfflat on events_f32(v) lists=1 op_type 'vector_l2_ops';
select seq from events_f32 where seq>=0 order by l2_distance(v,'[0,0]') limit 2;
select seq from events_f32 where seq>=0 order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=pre';
select seq, hex(serial(id)) as pk_bits from events_f32 where seq>=-1 order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=pre';
create table saved_f32 (seq int);
begin;
insert into saved_f32 select seq from events_f32 where seq>=0 order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=pre';
commit;

-- Single-sign control tables never contain the other signed-zero representation.
create table positive_only (id float primary key, seq int, v vecf32(2) not null);
insert into positive_only values (cast('0.0' as float),0,'[0.125,0]'),(1,1,'[1,0]'),(2,2,'[2,0]');
create index positive_ivf using ivfflat on positive_only(v) lists=1 op_type 'vector_l2_ops';
select seq from positive_only where seq>=0 order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=pre';
create table negative_only (id double primary key, seq int, v vecf32(2) not null);
insert into negative_only values (cast('-0.0' as double),-1,'[0.225,0]'),(1,1,'[1,0]'),(2,2,'[2,0]');
create index negative_ivf using ivfflat on negative_only(v) lists=1 op_type 'vector_l2_ops';
select seq from negative_only where seq>=-1 order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=pre';

-- @session:id=1{
select id from ivf_sql_topk_semantics.saved_docs order by id;
select seq from ivf_sql_topk_semantics.saved_f64 order by seq;
select seq from ivf_sql_topk_semantics.saved_f32 order by seq;
-- @session}

set session probe_limit = @saved_probe;
set session enable_vector_prefilter_by_default = @saved_pre;
set session enable_vector_auto_mode_by_default = @saved_auto;
set session experimental_ivf_index = @saved_ivf;
drop database ivf_sql_topk_semantics;
