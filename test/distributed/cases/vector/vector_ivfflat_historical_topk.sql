-- Both vectors qualify at the old snapshot. Later updates reverse their rank,
-- and a delete removes the nearest vector of the second group.
set @historical_ivf_saved = @@experimental_ivf_index;
set experimental_ivf_index = 1;
drop snapshot if exists ivf_topk_before;
drop snapshot if exists ivf_topk_after;
drop database if exists ivf_topk_history;
create database ivf_topk_history;
use ivf_topk_history;
create table docs(id int primary key, g int, v vecf32(2), key ig(g));
insert into docs values (1,7,'[3,0]'),(2,7,'[8,0]'),(3,8,'[2,0]'),(4,8,'[9,0]'),(5,7,'[9,0]'),(6,7,NULL);
create index iv using ivfflat on docs(v) lists=1 op_type 'vector_l2_ops';
create snapshot ivf_topk_before for database ivf_topk_history;
update docs set v='[1,0]' where id=2;
delete from docs where id=3;
create snapshot ivf_topk_after for database ivf_topk_history;
update docs set v='[0,0]' where id=5;
select d.id from docs {snapshot='ivf_topk_before'} as d where d.g=7 and l2_distance(d.v,'[0,0]')<=10 order by l2_distance(d.v,'[0,0]') limit 1 by rank with option 'mode=pre';
select id from docs {snapshot='ivf_topk_before'} where g=7 and l2_distance(v,'[0,0]')<=10 order by l2_distance(v,'[0,0]') limit 1 offset 1 by rank with option 'mode=post';
select id from docs {snapshot='ivf_topk_before'} where g=7 and l2_distance(v,'[0,0]')<=10 order by l2_distance(v,'[0,0]') limit 1;
select id from docs {snapshot='ivf_topk_after'} where g=7 and l2_distance(v,'[0,0]')<=10 order by l2_distance(v,'[0,0]') limit 1 by rank with option 'mode=pre';
select id from docs where g=7 and l2_distance(v,'[0,0]')<=10 order by l2_distance(v,'[0,0]') limit 1 by rank with option 'mode=pre';
select id from docs {snapshot='ivf_topk_before'} where g=8 and l2_distance(v,'[0,0]')<=10 order by l2_distance(v,'[0,0]') limit 1 by rank with option 'mode=pre';
select id from docs {snapshot='ivf_topk_after'} where g=8 and l2_distance(v,'[0,0]')<=10 order by l2_distance(v,'[0,0]') limit 1 by rank with option 'mode=pre';
-- Explicit vector search omits NULL scores before pagination. Ordinary SQL sorts them.
select id from docs {snapshot='ivf_topk_before'} where g=7 order by l2_distance(v,'[0,0]') limit 5 by rank with option 'mode=pre';
select id from docs {snapshot='ivf_topk_before'} where id=6 order by l2_distance(v,'[0,0]') limit 1 by rank with option 'mode=pre';
select id from docs {snapshot='ivf_topk_before'} where g=7 order by l2_distance(v,'[0,0]') limit 1;
drop snapshot ivf_topk_before;
drop snapshot ivf_topk_after;
drop database ivf_topk_history;
set experimental_ivf_index = @historical_ivf_saved;
