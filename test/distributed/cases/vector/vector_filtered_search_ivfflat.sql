-- IVFFLAT filtered search modes (#28988, #26241). mode=pre and mode=iterative search only the
-- rows that pass the filter: inside the index search when INCLUDE columns or the primary
-- key cover it (iterative), else through the keys of the filtered rows (a membership
-- join). mode=pre searches the nprobe nearest lists once. mode=iterative probes the
-- nearest lists in rounds until it holds the candidate budget, all lists are probed, or
-- max_nprobe is reached; a membership set of 100 keys or fewer is scanned in every list.
-- mode=include is an alias of mode=iterative. Each query is compared with mode=force.
drop database if exists vector_filtered_search_ivfflat;
create database vector_filtered_search_ivfflat;
use vector_filtered_search_ivfflat;

set experimental_ivf_index = 1;
set @saved_probe_limit = @@probe_limit;
set probe_limit = 5;

-- ids 1..500 have category 0, 501..1000 category 1; tag is NULL on every 3rd row
create table t(id bigint primary key, category int not null, tag int, v vecf32(2));
insert into t select result, if(result <= 500, 0, 1), if(result % 3 = 0, null, result % 10), cast(concat('[', result, ',0]') as vecf32(2)) from generate_series(1, 1000, 1) g;
create index i using ivfflat on t(v) lists = 10 op_type 'vector_l2_ops';

-- the issue fixture: the nearest lists hold no qualifying row; the search selects the
-- entries whose key is in the membership set and extends its lists to them
set vector_membership_ratio = 1;
-- @separator:table
-- @regex("Join Type: SEMI", true)
-- @regex("selection_rows=500 ", true)
explain analyze select id from t where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=iterative';
set vector_membership_ratio = 0.01;
-- a membership of 500 of 1000 rows is above the ratio: no selection, the membership rounds
-- @separator:table
-- @regex("Join Type: SEMI", true)
-- @regex("selection_rows=0 ", true)
explain analyze select id from t where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=iterative';
select count(*) from (select id from t where category = 1 order by l2_distance(v, '[0,0]') limit 10) x;
select group_concat(id order by id) from (select id from t where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=iterative') x;
select group_concat(id order by id) from (select id from t where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=force') x;

-- max_nprobe below what the filter needs returns a short page; raised, it fills
select count(*) from (select id from t where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=iterative', 'max_nprobe=2') x;
select group_concat(id order by id) from (select id from t where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=iterative', 'nprobe=1', 'max_nprobe=10') x;

-- qualifying row counts: none, fewer than k, exactly k, more than k
select count(*) from (select id from t where category = 9 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=iterative') x;
select group_concat(id order by id) from (select id from t where id in (3, 700, 999) order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=iterative') x;
select group_concat(id order by id) from (select id from t where id between 991 and 1000 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=iterative') x;
select group_concat(id order by id) from (select id from t where id % 7 = 0 order by l2_distance(v, '[500,0]') limit 6 by rank with option 'mode=iterative') x;
select group_concat(id order by id) from (select id from t where id % 7 = 0 order by l2_distance(v, '[500,0]') limit 6 by rank with option 'mode=force') x;

-- a filter on the primary key alone runs in the index search: iterative widens its first round
-- to the lists that hold the passing rows, here every list; post searches once
-- @separator:table
-- @regex("Index Filter", true)
-- @regex("round_count=1 buckets_searched=10", true)
explain analyze select id from t where id between 991 and 1000 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=iterative';
select count(*) from (select id from t where id between 991 and 1000 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=post') x;

-- combined and NULL predicates
select group_concat(id order by id) from (select id from t where category = 1 and (tag = 4 or tag is null) order by l2_distance(v, '[0,0]') limit 5 by rank with option 'mode=iterative') x;
select group_concat(id order by id) from (select id from t where category = 1 and (tag = 4 or tag is null) order by l2_distance(v, '[0,0]') limit 5 by rank with option 'mode=force') x;

-- LIMIT with OFFSET
select group_concat(id order by id) from (select id from t where category = 1 order by l2_distance(v, '[0,0]') limit 5 offset 5 by rank with option 'mode=iterative') x;

-- prepared LIMIT
prepare s from 'select group_concat(id order by id) from (select id from t where category = 1 order by l2_distance(v, ''[0,0]'') limit ? by rank with option ''mode=iterative'') x';
set @k = 3;
execute s using @k;
set @k = 7;
execute s using @k;
deallocate prepare s;

-- mode=pre searches the nprobe nearest lists once: the nearest lists hold no qualifying row
-- @separator:table
-- @regex("Join Type: SEMI", true)
-- @regex("Vector Index Search Summary: search_count=([1-9][0-9]*) round_count=\1 buckets_searched=[1-9][0-9]* bucket_windows=0:5(?:, 0:5)*(?:, \.\.\.\([1-9][0-9]* skipped\)\.\.\., 0:5(?:, 0:5)*)? row_limits=", true)
explain analyze select id from t where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=pre';
-- @separator:table
-- @regex("Adaptive Top", false)
-- @regex("Vector Index Search Summary: search_count=([1-9][0-9]*) round_count=\1 buckets_searched=[1-9][0-9]* bucket_windows=0:5(?:, 0:5)*(?:, \.\.\.\([1-9][0-9]* skipped\)\.\.\., 0:5(?:, 0:5)*)? row_limits=", true)
explain analyze select id from t where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=post';
select count(*) from (select id from t where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select id from t where id in (3, 700, 999) order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=pre') x;

-- With all ten lists eligible, ids 600..1000 guarantee a full page for any draw.
-- Sampling the predicate again after candidate selection can shorten the page.
select count(*) from (select id from t
where id >= 600 or hex(random_bytes(category + 1)) < '16'
order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=pre', 'nprobe=10') x;

-- Both explicit modes override the session budget with nprobe=1. Of the nearest
-- unfiltered candidates only two hit the exact top four for file_id=1.
create table t_probe(id bigint primary key, file_id int not null, v vecf32(2));
insert into t_probe select result, 0, cast(concat('[', floor((result - 1) / 256) * 100, ',0]') as vecf32(2)) from generate_series(1, 1024, 1) g;
create index i_probe using ivfflat on t_probe(v) lists = 4 op_type 'vector_l2_ops';
insert into t_probe select 2000 + result, 1, cast(concat('[', 8 + result / 100, ',0]') as vecf32(2)) from generate_series(1, 128, 1) g;
insert into t_probe values (1101,1,'[3.25,0]'),(1102,1,'[4,0]'),(1103,1,'[7,0]'),(1201,2,'[3.5,0]'),(1202,2,'[100,0]'),(1203,2,'[200,0]');
-- @separator:table
-- @regex("Vector Index Search Summary: search_count=([1-9][0-9]*) round_count=\1 buckets_searched=\1 bucket_windows=0:1(?:, 0:1)*(?:, \.\.\.\([1-9][0-9]* skipped\)\.\.\., 0:1(?:, 0:1)*)? row_limits=", true)
explain analyze select id from t_probe where file_id = 1 order by l2_distance(v, '[3,0]') limit 4 by rank with option 'mode=pre', 'nprobe=1';
-- @separator:table
-- @regex("Adaptive Top", false)
-- @regex("Vector Index Search Summary: search_count=([1-9][0-9]*) round_count=\1 buckets_searched=\1 bucket_windows=0:1(?:, 0:1)*(?:, \.\.\.\([1-9][0-9]* skipped\)\.\.\., 0:1(?:, 0:1)*)? row_limits=", true)
explain analyze select id from t_probe where file_id = 1 order by l2_distance(v, '[3,0]') limit 4 by rank with option 'mode=post', 'nprobe=1';
create temporary table exact_ids(id bigint primary key);
insert into exact_ids select id from t_probe where file_id = 1 order by l2_distance(v, '[3,0]') limit 4 by rank with option 'mode=force';
select group_concat(id order by id) as exact_top4 from exact_ids;
select count(*) as pre_hits from (select id from t_probe where file_id = 1 order by l2_distance(v, '[3,0]') limit 4 by rank with option 'mode=pre', 'nprobe=1') p join exact_ids e on p.id = e.id;
select count(*) as post_hits from (select id from t_probe where file_id = 1 order by l2_distance(v, '[3,0]') limit 4 by rank with option 'mode=post', 'nprobe=1') p join exact_ids e on p.id = e.id;
drop temporary table exact_ids;

-- Three membership keys take the exact all-list path in one round.
-- @separator:table
-- @regex("Vector Index Search Summary: search_count=([1-9][0-9]*) round_count=\1 buckets_searched=[1-9][0-9]* bucket_windows=0:4(?:, 0:4)*(?:, \.\.\.\([1-9][0-9]* skipped\)\.\.\., 0:4(?:, 0:4)*)? row_limits=", true)
explain analyze select id from t_probe where file_id = 2 order by l2_distance(v, '[3,0]') limit 4 by rank with option 'mode=pre', 'nprobe=1';
select id from t_probe where file_id = 2 order by l2_distance(v, '[3,0]') limit 4 by rank with option 'mode=pre', 'nprobe=1';

-- Two lists with 129 matches bypass the small-set shortcut. Only id 257 is in
-- the near list. Insert all rows together before indexing, with 256 closer
-- distractors in each list, so the 20 unfiltered candidates cannot fill POST's page.
create table t_auto(id bigint primary key, file_id int not null, v vecf32(2));
insert into t_auto select result, if(result = 257 or result > 513, 1, 0), cast(concat('[', case when result < 257 then 0 when result = 257 then 10 when result <= 513 then 100 else 110 + (result - 513) / 100 end, ',0]') as vecf32(2)) from generate_series(1, 641, 1) g;
create index i_auto using ivfflat on t_auto(v) lists = 2 op_type 'vector_l2_ops';
-- Publish filter statistics before planning AUTO, which can choose FORCE for a tiny estimate.
-- @regex("returnStr[^\n]*OK", true)
select mo_ctl('dn', 'flush', 'vector_filtered_search_ivfflat.t_auto');
-- @regex("\bOK\b", true)
analyze table t_auto(file_id) fullscan;
select count(*) as membership_keys from t_auto where file_id = 1;
select count(*) as post_rows from (select id from t_auto where file_id = 1 order by l2_distance(v, '[0,0]') limit 4 by rank with option 'mode=post', 'nprobe=2') p;
select group_concat(id order by id) as pre_one_list_ids from (select id from t_auto where file_id = 1 order by l2_distance(v, '[0,0]') limit 4 by rank with option 'mode=pre', 'nprobe=1') p;
select group_concat(id order by id) as force_ids from (select id from t_auto where file_id = 1 order by l2_distance(v, '[0,0]') limit 4 by rank with option 'mode=force') f;
-- auto runs one search, selected from the filter's estimated selectivity.
-- @separator:table
-- @regex("Adaptive Top", false)
-- @regex("Vector Index Scan", true)
explain select id from t_auto where file_id = 1 order by l2_distance(v, '[0,0]') limit 4 by rank with option 'mode=auto', 'nprobe=1';
-- @separator:table
-- @regex("Vector Index Search Summary: search_count=1 ", true)
-- @regex("Adaptive Top", false)
explain analyze select id from t_auto where file_id = 1 order by l2_distance(v, '[0,0]') limit 4 by rank with option 'mode=auto', 'nprobe=1';
select group_concat(id order by id) as auto_ids from (select id from t_auto where file_id = 1 order by l2_distance(v, '[0,0]') limit 4 by rank with option 'mode=auto', 'nprobe=1') a;
-- auto may return a short page only at an explicit max_nprobe below the number of lists; here
-- step 1 counts the 129 members, so auto runs the exact search and the page is full
select count(*) as auto_capped_rows from (select id from t_auto where file_id = 1 order by l2_distance(v, '[0,0]') limit 4 by rank with option 'mode=auto', 'nprobe=1', 'max_nprobe=1') a;
-- without a filter auto widens past a list that holds fewer rows than LIMIT; post does not
select count(*) as unfiltered_post_rows from (select id from t_auto order by l2_distance(v, '[0,0]') limit 300 by rank with option 'mode=post', 'nprobe=1') p;
select count(*) as unfiltered_auto_rows from (select id from t_auto order by l2_distance(v, '[0,0]') limit 300 by rank with option 'mode=auto', 'nprobe=1') a;
select count(*) as unfiltered_capped_rows from (select id from t_auto order by l2_distance(v, '[0,0]') limit 300 by rank with option 'mode=auto', 'nprobe=1', 'max_nprobe=1') a;

-- mode=include is an alias of mode=iterative
select group_concat(id order by id) from (select id from t where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=include') x;

-- a zero query vector ties every centroid under cosine: the rounds scan each list once
create table t_cos(id bigint primary key, v vecf32(4));
insert into t_cos select result, cast(concat('[', sin(result), ',', cos(result * 1.3), ',', sin(result * 0.7), ',', cos(result * 2.1), ']') as vecf32(4)) from generate_series(1, 3000, 1) g;
create index i_cos using ivfflat on t_cos(v) lists = 16 op_type 'vector_cosine_ops';
create table t_cos_ref(id bigint primary key, category int);
insert into t_cos_ref select result, result % 2 from generate_series(1, 3000, 1) g;
select count(*), count(distinct id) from (select id from t_cos where id < 300 order by cosine_distance(v, '[0,0,0,0]') limit 37 by rank with option 'mode=iterative') x;
select count(*), count(distinct id) from (select c.id from t_cos c where c.id in (select id from t_cos_ref where category = 1) order by cosine_distance(c.v, '[0,0,0,0]') limit 37 by rank with option 'mode=iterative') x;

-- INCLUDE columns: the default mode, pre and iterative run the INCLUDE filter in the index
-- search; post does not; post runs a primary-key filter in the index search
create table t_inc(id bigint primary key, category int not null, tag int, v vecf32(2));
insert into t_inc select id, category, tag, v from t;
create index i_inc using ivfflat on t_inc(v) lists = 10 op_type 'vector_l2_ops' include(category);
-- The default selects the entries that pass a filter on INCLUDE columns and the primary
-- key, then searches every list exactly when that reads no more blocks than the lists the
-- first round chose, the index lists otherwise. Each table here is one block.
-- @separator:table
-- @regex("Vector Index Auto Decision: counted_rows=500 decision=exact", true)
explain analyze select id from t_inc where category = 1 order by l2_distance(v, '[0,0]') limit 10;
-- @separator:table
-- @regex("Vector Index Auto Decision: counted_rows=10 decision=exact", true)
explain analyze select id from t_inc where category = 1 and id > 990 order by l2_distance(v, '[0,0]') limit 10;
select group_concat(id order by id) from (select id from t_inc where category = 1 and id > 990 order by l2_distance(v, '[0,0]') limit 10) x;
set enable_vector_auto_mode_by_default = 0;
-- @separator:table
-- @regex("Index Filter: [^\n]*category", true)
explain select id from t_inc where category = 1 order by l2_distance(v, '[0,0]') limit 10;
set enable_vector_auto_mode_by_default = 1;
-- @separator:table
-- @regex("Index Filter: [^\n]*category", true)
-- @regex("Join Type: SEMI", false)
explain select id from t_inc where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=iterative';
-- post is one index search: a filter on an INCLUDE column runs after it, with no force fallback
-- @separator:table
-- @regex("Index Filter: [^\n]*category", false)
-- @regex("Adaptive Top", false)
explain select id from t_inc where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=post';
select id from t_inc where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=post';
-- @separator:table
-- @regex("Index Filter: [^\n]*category", true)
-- @regex("Join Type: SEMI", false)
explain select id from t_inc where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=pre';
select group_concat(id order by id) from (select id from t_inc where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=pre', 'nprobe=10') x;
-- a filter outside the INCLUDE columns goes through membership; the membership producer
-- scan also applies the INCLUDE filter, so the key set holds only rows that pass both
-- @separator:table
-- @regex("Index Filter: [^\n]*category", true)
-- @regex("Join Type: SEMI", true)
-- @regex("Filter Cond: \(t_inc.tag = 4\), \(t_inc.category = 1\)", true)
explain select id from t_inc where category = 1 and tag = 4 order by l2_distance(v, '[0,0]') limit 5 by rank with option 'mode=pre';
select group_concat(id order by id) from (select id from t_inc where category = 1 and tag = 4 order by l2_distance(v, '[0,0]') limit 5 by rank with option 'mode=pre', 'nprobe=10') x;
select group_concat(id order by id) from (select id from t_inc where category = 1 and tag = 4 order by l2_distance(v, '[0,0]') limit 5 by rank with option 'mode=force') x;
-- pre runs a filter on INCLUDE columns and the primary key in one search of the nprobe
-- lists, not as an exact membership set: 10 qualifying rows outside those lists are not
-- found; iterative widens and finds them
select count(*) from (select id from t_inc where category = 1 and id > 990 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select id from t_inc where category = 1 and id > 990 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=iterative') x;
-- @separator:table
-- @regex("Index Filter: [^\n]*__mo_index_pri_col > 500", true)
-- @regex("Index Filter: [^\n]*category", false)
explain select id from t_inc where category = 1 and id > 500 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=post';
select group_concat(id order by id) from (select id from t_inc where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=iterative') x;

-- The default evaluates a filter on INCLUDE columns once, over flushed blocks, rows not yet
-- flushed, deleted rows and the transaction's own writes, and matches force in each case
create table t_sel(id bigint primary key, category int not null, v vecf32(2));
insert into t_sel select result, result % 20, concat('[', result % 97, ',', result % 89, ']') from generate_series(1, 4000) g;
create index i_sel using ivfflat on t_sel(v) lists = 8 op_type 'vector_l2_ops' include(category);
-- @ignore:0
select mo_ctl('dn', 'checkpoint', '');
insert into t_sel select result, result % 20, concat('[', result % 97, ',', result % 89, ']') from generate_series(4001, 4400) g;
delete from t_sel where id % 7 = 0;
-- @separator:table
-- @regex("Vector Index Auto Decision: counted_rows=189 decision=exact", true)
explain analyze select id from t_sel where category = 3 order by l2_distance(v, '[0.3,0.7]') limit 10;
select group_concat(id order by id) from (select id from t_sel where category = 3 order by l2_distance(v, '[0.3,0.7]') limit 10) x;
select group_concat(id order by id) from (select id from t_sel where category = 3 order by l2_distance(v, '[0.3,0.7]') limit 10 by rank with option 'mode=force') x;
-- @separator:table
-- @regex("Vector Index Auto Decision: counted_rows=5 decision=exact", true)
explain analyze select id from t_sel where category = 3 and id > 4300 order by l2_distance(v, '[0.3,0.7]') limit 10;
select group_concat(id order by id) from (select id from t_sel where category = 3 and id > 4300 order by l2_distance(v, '[0.3,0.7]') limit 10) x;
select group_concat(id order by id) from (select id from t_sel where category = 3 and id > 4300 order by l2_distance(v, '[0.3,0.7]') limit 10 by rank with option 'mode=force') x;
begin;
insert into t_sel values (5001, 3, '[0.3,0.7]'), (5002, 3, '[0.4,0.7]'), (5003, 4, '[0.3,0.7]');
delete from t_sel where id = 4323;
select group_concat(id order by id) from (select id from t_sel where category = 3 and id > 4300 order by l2_distance(v, '[0.3,0.7]') limit 10) x;
select group_concat(id order by id) from (select id from t_sel where category = 3 and id > 4300 order by l2_distance(v, '[0.3,0.7]') limit 10 by rank with option 'mode=force') x;
select group_concat(id order by id) from (select id from t_sel where category = 3 order by l2_distance(v, '[0.3,0.7]') limit 10) x;
select group_concat(id order by id) from (select id from t_sel where category = 3 order by l2_distance(v, '[0.3,0.7]') limit 10 by rank with option 'mode=force') x;
rollback;

-- A filter outside the INCLUDE columns reaches the selection as the exact membership set of
-- the PRE join: the selection keeps the entries that pass the INCLUDE filter and whose key
-- is in the set, over flushed blocks, rows not yet flushed and deleted rows. Each mode
-- matches force.
create table t_mem(id bigint primary key, category int not null, tag int not null, v vecf32(2));
insert into t_mem select result, result % 20, result % 150, concat('[', result % 97, ',', result % 89, ']') from generate_series(1, 4000) g;
create index i_mem using ivfflat on t_mem(v) lists = 8 op_type 'vector_l2_ops' include(category);
-- @ignore:0
select mo_ctl('dn', 'checkpoint', '');
insert into t_mem select result, result % 20, result % 150, concat('[', result % 97, ',', result % 89, ']') from generate_series(4001, 4400) g;
delete from t_mem where id % 7 = 0;
select count(*) from t_mem where tag < 50;
select count(*) from t_mem where tag < 50 and category = 3;
set vector_membership_ratio = 1;
-- @separator:table
-- @regex("Join Type: SEMI", true)
-- @regex("Vector Index Auto Decision: counted_rows=1285 decision=exact", true)
explain analyze select id from t_mem where tag < 50 order by l2_distance(v, '[0.3,0.7]') limit 10;
set vector_membership_ratio = 0.01;
select group_concat(id order by id) from (select id from t_mem where tag < 50 order by l2_distance(v, '[0.3,0.7]') limit 10) x;
select group_concat(id order by id) from (select id from t_mem where tag < 50 order by l2_distance(v, '[0.3,0.7]') limit 10 by rank with option 'mode=auto') x;
select group_concat(id order by id) from (select id from t_mem where tag < 50 order by l2_distance(v, '[0.3,0.7]') limit 10 by rank with option 'mode=pre', 'nprobe=8') x;
select group_concat(id order by id) from (select id from t_mem where tag < 50 order by l2_distance(v, '[0.3,0.7]') limit 10 by rank with option 'mode=iterative') x;
select group_concat(id order by id) from (select id from t_mem where tag < 50 order by l2_distance(v, '[0.3,0.7]') limit 10 by rank with option 'mode=force') x;
-- @separator:table
-- @regex("Join Type: SEMI", true)
-- @regex("Index Filter: [^\n]*category", true)
-- @regex("Vector Index Auto Decision: counted_rows=65 decision=exact", true)
explain analyze select id from t_mem where tag < 50 and category = 3 order by l2_distance(v, '[0.3,0.7]') limit 10;
select group_concat(id order by id) from (select id from t_mem where tag < 50 and category = 3 order by l2_distance(v, '[0.3,0.7]') limit 10) x;
select group_concat(id order by id) from (select id from t_mem where tag < 50 and category = 3 order by l2_distance(v, '[0.3,0.7]') limit 10 by rank with option 'mode=auto') x;
select group_concat(id order by id) from (select id from t_mem where tag < 50 and category = 3 order by l2_distance(v, '[0.3,0.7]') limit 10 by rank with option 'mode=pre', 'nprobe=8') x;
select group_concat(id order by id) from (select id from t_mem where tag < 50 and category = 3 order by l2_distance(v, '[0.3,0.7]') limit 10 by rank with option 'mode=iterative') x;
select group_concat(id order by id) from (select id from t_mem where tag < 50 and category = 3 order by l2_distance(v, '[0.3,0.7]') limit 10 by rank with option 'mode=force') x;
-- 25 rows pass: iterative extends its lists to all of them
select group_concat(id order by id) from (select id from t_mem where tag = 7 order by l2_distance(v, '[0.3,0.7]') limit 10 by rank with option 'mode=iterative') x;
select group_concat(id order by id) from (select id from t_mem where tag = 7 order by l2_distance(v, '[0.3,0.7]') limit 10 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select id from t_mem where tag = 7 order by l2_distance(v, '[0.3,0.7]') limit 10 by rank with option 'mode=force') x;
-- no row passes both
select count(*) from (select id from t_mem where tag = 7 and category = 8 order by l2_distance(v, '[0.3,0.7]') limit 10 by rank with option 'mode=iterative') x;

-- A sequence filter in pre and iterative is evaluated once per row: the query runs the
-- exact sort. Each mode uses its own sequence; force is the control.
create table t_seq(id bigint primary key, v vecf32(2));
insert into t_seq values (1, '[1,0]');
create index i_seq using ivfflat on t_seq(v) lists = 1 op_type 'vector_l2_ops';
create sequence s_pre start with 1;
select id from t_seq where nextval('s_pre') = '1' order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=pre';
select currval('s_pre');
create sequence s_iterative start with 1;
select id from t_seq where nextval('s_iterative') = '1' order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=iterative';
select currval('s_iterative');
create sequence s_force start with 1;
select id from t_seq where nextval('s_force') = '1' order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=force';
select currval('s_force');

-- a query vector from a provider row: APPLY searches per row with the membership of the
-- filtered rows (#34376), so every mode but post fills the page from qualifying rows
create table t_prov(id bigint primary key, category int not null, v vecf32(2));
insert into t_prov select result, result % 50, cast(concat('[', result, ',0]') as vecf32(2)) from generate_series(1, 5000, 1) g;
create index i_prov using ivfflat on t_prov(v) lists = 8 op_type 'vector_l2_ops';
create table qv(name varchar(10) primary key, v vecf32(2) not null);
insert into qv values ('lo', '[0,0]'), ('hi', '[4001,0]');
-- @separator:table
-- @regex("CROSS APPLY", true)
-- @regex("Join Type: SEMI", true)
-- @regex("Vector Index Scan on", true)
explain select d.id from t_prov d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre', 'nprobe=8';
select d.id from t_prov d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre', 'nprobe=8';
select d.id from t_prov d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=iterative', 'nprobe=8';
select d.id from t_prov d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=auto', 'nprobe=8';
select d.id from t_prov d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5;
select d.id from t_prov d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=force';
-- post filters the unfiltered candidates after the search: a short page
select d.id from t_prov d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=post', 'nprobe=8';
-- a provider of several rows keeps the exact sort: only a provider of at most one row
-- runs the search per row (#29702)
-- @separator:table
-- @regex("CROSS APPLY", false)
explain select d.id from t_prov d join qv where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre', 'nprobe=8';
select d.id from t_prov d join qv where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre', 'nprobe=8';
select d.id from t_prov d join qv where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=force';
-- no qualifying row
select d.id from t_prov d join qv on qv.name = 'lo' where d.category = 99 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre', 'nprobe=8';

set probe_limit = @saved_probe_limit;
drop database vector_filtered_search_ivfflat;
