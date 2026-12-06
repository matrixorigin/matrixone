drop database if exists ivf_pre_compact_keys;
create database ivf_pre_compact_keys;
use ivf_pre_compact_keys;
set @old_ivf = @@session.experimental_ivf_index;
set session experimental_ivf_index = 1;

create table docs(id varchar(32) primary key, cat varchar(12) not null, seq int not null, v vecf32(2) not null);
insert into docs select lpad(result, 8, '0'), if(result % 2 = 0, 'text', 'image'), result, cast(concat('[', result, ',0]') as vecf32(2)) from generate_series(1, 512) g;
create index cat_idx on docs(cat);
create index vec_idx using ivfflat on docs(v) lists=1 op_type 'vector_l2_ops';

-- #33948: compact exact membership at 100 and 101 keys, with closer nonmembers.
select id, l2_distance(v, '[202.5,0]') as d from docs where id in (select id from docs where cat = 'text' and seq between 2 and 200) order by d limit 3 by rank with option 'mode=pre', 'nprobe=1';
select id, l2_distance(v, '[202.5,0]') as d from docs where id in (select id from docs where cat = 'text' and seq between 2 and 202) order by d limit 3 by rank with option 'mode=pre', 'nprobe=1';
select id, l2_distance(v, '[202.5,0]') as d from docs where id in (select id from docs where cat = 'text' and seq between 2 and 202) order by d limit 3 offset 1 by rank with option 'mode=pre', 'nprobe=1';
select id from docs where id in (select id from docs where cat = 'text' and seq < 1) order by l2_distance(v, '[202.5,0]') limit 3 by rank with option 'mode=pre', 'nprobe=1';

-- #33947: the category index supplies PKs qualified by the source range.
select id, l2_distance(v, '[202.5,0]') as d from docs where cat = 'text' and id between '00000002' and '00000200' order by d limit 3 by rank with option 'mode=pre', 'nprobe=1';
select id, l2_distance(v, '[202.5,0]') as d from docs where cat = 'text' and id between '00000002' and '00000202' order by d limit 3 by rank with option 'mode=pre', 'nprobe=1';
select id, l2_distance(v, '[202.5,0]') as d from docs where cat = 'text' order by d limit 3 by rank with option 'mode=pre', 'nprobe=1';

set session experimental_ivf_index = @old_ivf;
drop database ivf_pre_compact_keys;
