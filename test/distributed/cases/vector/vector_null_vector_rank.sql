drop database if exists vector_null_vector_rank;
create database vector_null_vector_rank;
use vector_null_vector_rank;

set @saved_ivf = @@experimental_ivf_index;
set @saved_pre = @@enable_vector_prefilter_by_default;
set @saved_auto = @@enable_vector_auto_mode_by_default;
set session experimental_ivf_index = 1;
set session enable_vector_prefilter_by_default = 0;
set session enable_vector_auto_mode_by_default = 0;

-- 200 rows; only ids 1, 3, 10 and 20 have a vector. Ids 1..3 are category 1.
create table docs (id bigint primary key, category int, v vecf32(2), w vecf32(2));
insert into docs select result, if(result <= 3, 1, 0), null, null from generate_series(1, 200, 1) g;
update docs set v = '[1,0]', w = '[1,0]' where id = 10;
update docs set v = '[3,0]', w = '[3,0]' where id = 20;
update docs set v = '[2,0]', w = '[2,0]' where id = 1;
update docs set v = '[4,0]', w = '[4,0]' where id = 3;
create index docs_ivf using ivfflat on docs(v) lists=1 op_type 'vector_l2_ops';
create table tags (id bigint primary key, tag varchar(10));
insert into tags select result, 't' from generate_series(1, 200, 1) g;

-- A BY RANK query never returns a row whose vector is NULL, in any mode and order.
select id from docs order by l2_distance(v,'[0,0]') limit 5 by rank with option 'mode=auto';
select id from docs order by l2_distance(v,'[0,0]') limit 5 by rank with option 'mode=post';
select id from docs order by l2_distance(v,'[0,0]') limit 5 by rank with option 'mode=pre';
select id from docs order by l2_distance(v,'[0,0]') limit 5 by rank with option 'mode=force';
select id from docs order by l2_distance(v,'[0,0]') desc limit 5 by rank with option 'mode=force';
select id from docs order by cosine_distance(v,'[1,1]') limit 5 by rank with option 'mode=force';
select id from docs order by l2_distance(w,'[0,0]') limit 5 by rank with option 'mode=force';
select id, l2_distance(v,'[0,0]') as d from docs order by d limit 5 by rank with option 'mode=force';
select id from docs where category = 1 order by l2_distance(v,'[0,0]') limit 3 by rank with option 'mode=auto';
select id from docs where category = 1 order by l2_distance(v,'[0,0]') limit 3 by rank with option 'mode=force';
select d.id from docs d join tags t on d.id = t.id order by l2_distance(d.v,'[0,0]') limit 5 by rank with option 'mode=force';
(select id, w from docs where id <= 10) union all (select id, w from docs where id > 10) order by l2_distance(w,'[0,0]') limit 5 by rank with option 'mode=force';
select id, w as q from docs order by l2_distance(q,'[0,0]') limit 5 by rank with option 'mode=force';
select w, count(*) from docs group by w order by l2_distance(w,'[0,0]') limit 5 by rank with option 'mode=force';

-- LIMIT and OFFSET count only rows whose vector is not NULL: the two pages of 2 are the
-- page of 4 in every mode, and OFFSET 4 is empty.
select id from docs order by l2_distance(v,'[0,0]') limit 2 offset 0 by rank with option 'mode=auto';
select id from docs order by l2_distance(v,'[0,0]') limit 2 offset 2 by rank with option 'mode=auto';
select id from docs order by l2_distance(v,'[0,0]') limit 2 offset 2 by rank with option 'mode=post';
select id from docs order by l2_distance(v,'[0,0]') limit 2 offset 2 by rank with option 'mode=pre';
select id from docs order by l2_distance(v,'[0,0]') limit 2 offset 2 by rank with option 'mode=force';
select id from docs order by l2_distance(v,'[0,0]') limit 2 offset 4 by rank with option 'mode=force';
select id from docs order by l2_distance(v,'[0,0]') desc limit 2 offset 2 by rank with option 'mode=force';
select id from docs where category = 1 order by l2_distance(v,'[0,0]') limit 1 offset 1 by rank with option 'mode=auto';
select id from docs where category = 1 order by l2_distance(v,'[0,0]') limit 1 offset 1 by rank with option 'mode=force';
select id from docs order by l2_distance(v,'[0,0]') limit 2 offset 2;
set session enable_vector_auto_mode_by_default = 1;
select id from docs where category = 1 order by l2_distance(v,'[0,0]') limit 1 offset 1;
set session enable_vector_auto_mode_by_default = 0;
-- A relational order counts NULL-vector rows in OFFSET.
select id from docs where category = 1 order by l2_distance(v,'[0,0]') desc limit 2 offset 1;

-- Without BY RANK, an index that serves the query still returns no NULL vector.
select id from docs order by l2_distance(v,'[0,0]') limit 5;
select id from docs where category = 1 order by l2_distance(v,'[0,0]') limit 3;
select id from docs where category = 1 order by l2_distance(v,'[0,0]'), id limit 3;
select d.id from docs d join tags t on d.id = t.id where d.category = 1 order by l2_distance(d.v,'[0,0]') limit 3;
set session enable_vector_prefilter_by_default = 1;
select id from docs where category = 1 order by l2_distance(v,'[0,0]') limit 3;
set session enable_vector_prefilter_by_default = 0;
set session enable_vector_auto_mode_by_default = 1;
select id from docs where category = 1 order by l2_distance(v,'[0,0]') limit 3;
set session enable_vector_auto_mode_by_default = 0;

-- Without BY RANK and without an index that serves the query, rows with a NULL vector stay.
select id from docs where category = 1 order by l2_distance(v,'[0,0]') desc limit 3;
select id from docs where category = 1 order by cosine_distance(v,'[1,1]') limit 3;
select id from docs where category = 1 order by l2_distance(w,'[0,0]') limit 3;
select id from docs where category = 1 order by l2_distance(v,'[0,0]');

-- A window function in the select list sees only the rows the ranked query returns.
select id, row_number() over (order by id) as rn from docs where category = 1 order by l2_distance(w,'[0,0]') limit 2 by rank with option 'mode=force';
select id, row_number() over (order by id) as rn from docs where category = 1 and w is not null order by l2_distance(w,'[0,0]') limit 2 by rank with option 'mode=force';
select id from docs where category = 1 order by l2_distance(w,'[0,0]') limit 2 by rank with option 'mode=force';

set session experimental_ivf_index = @saved_ivf;
set session enable_vector_prefilter_by_default = @saved_pre;
set session enable_vector_auto_mode_by_default = @saved_auto;
drop database vector_null_vector_rank;
