-- A filter on a varchar primary-key table builds a bloom membership. Three of 50000 rows pass,
-- and they lie farthest from the query point: the bloom filter is sized for the rows it is
-- tested against, so its false positives do not fill the candidates and mode=pre returns the
-- same rows, in the same distance order, as the exact search.
drop database if exists vector_ivf_bloom_membership;
create database vector_ivf_bloom_membership;
use vector_ivf_bloom_membership;

set experimental_ivf_index = 1;

create table t(id varchar(20) primary key, tag int, v vecf32(2));
insert into t select concat('k', result), if(result > 49997, 1, 0), cast(concat('[', result, ',0]') as vecf32(2)) from generate_series(1, 50000, 1) g;
create index i_ivf using ivfflat on t(v) lists = 4 op_type 'vector_l2_ops';

select id from t where tag = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=pre';
select id from t where tag = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=force';
select id from t where tag = 1 order by l2_distance(v, '[0,0]') limit 10;

-- The INCLUDE filter is checked by the index and the other filter by the membership's scan.
create table t2(id varchar(20) primary key, tag int, grp int, v vecf32(2));
insert into t2 select concat('k', result), result % 2, if(result > 49994, 1, 0), cast(concat('[', result, ',0]') as vecf32(2)) from generate_series(1, 50000, 1) g;
create index i_ivf2 using ivfflat on t2(v) lists = 4 op_type 'vector_l2_ops' include(tag);

select id from t2 where tag = 1 and grp = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=pre';
select id from t2 where tag = 1 and grp = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=force';
select id from t2 where tag = 1 and grp = 1 order by l2_distance(v, '[0,0]') limit 10;

drop database vector_ivf_bloom_membership;
