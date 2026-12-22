-- Hybrid fulltext + vector search (docs/design/20261008-index-search-scan.md).
-- A MATCH filter and a vector Top-K in one SELECT: ivfflat uses both the fulltext and
-- the vector index and post-filters its candidates, so a selective MATCH can return
-- fewer than k rows; hnsw uses both indexes and searches only the MATCH hits (PRE, a
-- SEMI join with a membership runtime filter); cagra and ivfpq use the fulltext index and
-- sort its hits exactly. With a query vector from a provider row, hnsw and ivfflat search
-- per row with the MATCH hits' membership (#34376). A MATCH only in the projection is
-- sorted exactly by every algorithm. Each EXPLAIN asserts which index scans the plan has. A subset claim counts
-- returned rows outside the exact matching set (expected 0). An exactness claim is
-- followed by the same query on t_ref_*, the same rows with only the fulltext index.
drop database if exists hybrid_ft_vec;
create database hybrid_ft_vec;
use hybrid_ft_vec;
set experimental_fulltext_index = 1;
set experimental_fulltext2_index = 1;
set experimental_hnsw_index = 1;
set experimental_ivf_index = 1;

create table src(id bigint primary key, body text, tag int, v vecf32(3) not null);
insert into src select result,
    case when result % 50 = 0 then 'needle anchor rare text'
         when result % 3 = 0 then 'needle anchor text'
         else 'plain text' end,
    result % 7,
    concat('[', result, ',', result + 1, ',', result + 2, ']')
from generate_series(1, 200) g;

create table t_ref_ft like src;
insert into t_ref_ft select * from src;
create fulltext index f on t_ref_ft(body);

create table t_ref_ft2 like src;
insert into t_ref_ft2 select * from src;
create fulltext2 index f on t_ref_ft2(body) with parser ngram;

create table t_ft_ivfflat like src;
insert into t_ft_ivfflat select * from src;
create fulltext index f on t_ft_ivfflat(body);
create index vi using ivfflat on t_ft_ivfflat(v) lists=4 op_type 'vector_l2_ops';

create table t_ft2_ivfflat like src;
insert into t_ft2_ivfflat select * from src;
create fulltext2 index f on t_ft2_ivfflat(body) with parser ngram;
create index vi using ivfflat on t_ft2_ivfflat(v) lists=4 op_type 'vector_l2_ops';

create table t_ft_hnsw like src;
insert into t_ft_hnsw select * from src;
create fulltext index f on t_ft_hnsw(body);
create index vi using hnsw on t_ft_hnsw(v)  op_type 'vector_l2_ops';

create table t_ft2_hnsw like src;
insert into t_ft2_hnsw select * from src;
create fulltext2 index f on t_ft2_hnsw(body) with parser ngram;
create index vi using hnsw on t_ft2_hnsw(v)  op_type 'vector_l2_ops';

-- ---------------- ft + ivfflat ----------------
-- natural-language MATCH
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
explain select id from t_ft_ivfflat where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
select id from t_ft_ivfflat where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
select id from t_ref_ft where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
-- boolean MATCH and a scalar filter
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
explain select id from t_ft_ivfflat where match(body) against('+needle +anchor' in boolean mode) and tag in (1,2,3) order by l2_distance(v,'[0,0,0]') limit 3;
select id from t_ft_ivfflat where match(body) against('+needle +anchor' in boolean mode) and tag in (1,2,3) order by l2_distance(v,'[0,0,0]') limit 3;
select id from t_ref_ft where match(body) against('+needle +anchor' in boolean mode) and tag in (1,2,3) order by l2_distance(v,'[0,0,0]') limit 3;
-- far query vector
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
explain select id from t_ft_ivfflat where match(body) against('needle') order by l2_distance(v,'[100,101,102]') limit 3;
select id from t_ft_ivfflat where match(body) against('needle') order by l2_distance(v,'[100,101,102]') limit 3;
select id from t_ref_ft where match(body) against('needle') order by l2_distance(v,'[100,101,102]') limit 3;
-- MATCH score projected
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
explain select id, match(body) against('needle') as s from t_ft_ivfflat where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
select id, match(body) against('needle') as s from t_ft_ivfflat where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
select id, match(body) against('needle') as s from t_ref_ft where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
-- selective MATCH, 4 of 200 rows
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
explain select id from t_ft_ivfflat where match(body) against('rare') order by l2_distance(v,'[0,0,0]') limit 3;
select count(*) as outside_exact from (select id from t_ft_ivfflat where match(body) against('rare') order by l2_distance(v,'[0,0,0]') limit 3) x where x.id not in (select id from t_ref_ft where match(body) against('rare'));
-- MATCH only in the projection
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", false)
explain select id, match(body) against('needle') as s from t_ft_ivfflat order by l2_distance(v,'[0,0,0]') limit 3;
select id, match(body) against('needle') as s from t_ft_ivfflat order by l2_distance(v,'[0,0,0]') limit 3;
select id, match(body) against('needle') as s from t_ref_ft order by l2_distance(v,'[0,0,0]') limit 3;

-- ---------------- ft2 + ivfflat ----------------
-- natural-language MATCH
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
explain select id from t_ft2_ivfflat where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
select id from t_ft2_ivfflat where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
select id from t_ref_ft2 where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
-- boolean MATCH and a scalar filter
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
explain select id from t_ft2_ivfflat where match(body) against('+needle +anchor' in boolean mode) and tag in (1,2,3) order by l2_distance(v,'[0,0,0]') limit 3;
select id from t_ft2_ivfflat where match(body) against('+needle +anchor' in boolean mode) and tag in (1,2,3) order by l2_distance(v,'[0,0,0]') limit 3;
select id from t_ref_ft2 where match(body) against('+needle +anchor' in boolean mode) and tag in (1,2,3) order by l2_distance(v,'[0,0,0]') limit 3;
-- far query vector
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
explain select id from t_ft2_ivfflat where match(body) against('needle') order by l2_distance(v,'[100,101,102]') limit 3;
select id from t_ft2_ivfflat where match(body) against('needle') order by l2_distance(v,'[100,101,102]') limit 3;
select id from t_ref_ft2 where match(body) against('needle') order by l2_distance(v,'[100,101,102]') limit 3;
-- MATCH score projected
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
explain select id, match(body) against('needle') as s from t_ft2_ivfflat where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
select id, match(body) against('needle') as s from t_ft2_ivfflat where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
select id, match(body) against('needle') as s from t_ref_ft2 where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
-- selective MATCH, 4 of 200 rows
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
explain select id from t_ft2_ivfflat where match(body) against('rare') order by l2_distance(v,'[0,0,0]') limit 3;
select count(*) as outside_exact from (select id from t_ft2_ivfflat where match(body) against('rare') order by l2_distance(v,'[0,0,0]') limit 3) x where x.id not in (select id from t_ref_ft2 where match(body) against('rare'));
-- MATCH only in the projection
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", false)
explain select id, match(body) against('needle') as s from t_ft2_ivfflat order by l2_distance(v,'[0,0,0]') limit 3;
select id, match(body) against('needle') as s from t_ft2_ivfflat order by l2_distance(v,'[0,0,0]') limit 3;
select id, match(body) against('needle') as s from t_ref_ft2 order by l2_distance(v,'[0,0,0]') limit 3;

-- ---------------- ft + hnsw ----------------
-- natural-language MATCH
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
-- @regex("Join Type: SEMI", true)
-- @regex("Fulltext Index Scan on[\s\S]*Fulltext Index Scan on", false)
explain select id from t_ft_hnsw where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
select id from t_ft_hnsw where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
select id from t_ref_ft where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
-- boolean MATCH and a scalar filter
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
-- @regex("Join Type: SEMI", true)
explain select id from t_ft_hnsw where match(body) against('+needle +anchor' in boolean mode) and tag in (1,2,3) order by l2_distance(v,'[0,0,0]') limit 3;
select id from t_ft_hnsw where match(body) against('+needle +anchor' in boolean mode) and tag in (1,2,3) order by l2_distance(v,'[0,0,0]') limit 3;
select id from t_ref_ft where match(body) against('+needle +anchor' in boolean mode) and tag in (1,2,3) order by l2_distance(v,'[0,0,0]') limit 3;
-- far query vector
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
-- @regex("Join Type: SEMI", true)
explain select id from t_ft_hnsw where match(body) against('needle') order by l2_distance(v,'[100,101,102]') limit 3;
select id from t_ft_hnsw where match(body) against('needle') order by l2_distance(v,'[100,101,102]') limit 3;
select id from t_ref_ft where match(body) against('needle') order by l2_distance(v,'[100,101,102]') limit 3;
-- MATCH score projected
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
-- @regex("Join Type: SEMI", true)
explain select id, match(body) against('needle') as s from t_ft_hnsw where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
select id, match(body) against('needle') as s from t_ft_hnsw where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
select id, match(body) against('needle') as s from t_ref_ft where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
-- selective MATCH, 4 of 200 rows
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
-- @regex("Join Type: SEMI", true)
explain select id from t_ft_hnsw where match(body) against('rare') order by l2_distance(v,'[0,0,0]') limit 3;
select id from t_ft_hnsw where match(body) against('rare') order by l2_distance(v,'[0,0,0]') limit 3;
select id from t_ref_ft where match(body) against('rare') order by l2_distance(v,'[0,0,0]') limit 3;
-- MATCH only in the projection
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", false)
explain select id, match(body) against('needle') as s from t_ft_hnsw order by l2_distance(v,'[0,0,0]') limit 3;
select id, match(body) against('needle') as s from t_ft_hnsw order by l2_distance(v,'[0,0,0]') limit 3;
select id, match(body) against('needle') as s from t_ref_ft order by l2_distance(v,'[0,0,0]') limit 3;

-- ---------------- ft2 + hnsw ----------------
-- natural-language MATCH
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
-- @regex("Join Type: SEMI", true)
explain select id from t_ft2_hnsw where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
select id from t_ft2_hnsw where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
select id from t_ref_ft2 where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
-- boolean MATCH and a scalar filter
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
-- @regex("Join Type: SEMI", true)
explain select id from t_ft2_hnsw where match(body) against('+needle +anchor' in boolean mode) and tag in (1,2,3) order by l2_distance(v,'[0,0,0]') limit 3;
select id from t_ft2_hnsw where match(body) against('+needle +anchor' in boolean mode) and tag in (1,2,3) order by l2_distance(v,'[0,0,0]') limit 3;
select id from t_ref_ft2 where match(body) against('+needle +anchor' in boolean mode) and tag in (1,2,3) order by l2_distance(v,'[0,0,0]') limit 3;
-- far query vector
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
-- @regex("Join Type: SEMI", true)
explain select id from t_ft2_hnsw where match(body) against('needle') order by l2_distance(v,'[100,101,102]') limit 3;
select id from t_ft2_hnsw where match(body) against('needle') order by l2_distance(v,'[100,101,102]') limit 3;
select id from t_ref_ft2 where match(body) against('needle') order by l2_distance(v,'[100,101,102]') limit 3;
-- MATCH score projected
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
-- @regex("Join Type: SEMI", true)
explain select id, match(body) against('needle') as s from t_ft2_hnsw where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
select id, match(body) against('needle') as s from t_ft2_hnsw where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
select id, match(body) against('needle') as s from t_ref_ft2 where match(body) against('needle') order by l2_distance(v,'[0,0,0]') limit 3;
-- selective MATCH, 4 of 200 rows
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
-- @regex("Join Type: SEMI", true)
explain select id from t_ft2_hnsw where match(body) against('rare') order by l2_distance(v,'[0,0,0]') limit 3;
select id from t_ft2_hnsw where match(body) against('rare') order by l2_distance(v,'[0,0,0]') limit 3;
select id from t_ref_ft2 where match(body) against('rare') order by l2_distance(v,'[0,0,0]') limit 3;
-- MATCH only in the projection
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", false)
explain select id, match(body) against('needle') as s from t_ft2_hnsw order by l2_distance(v,'[0,0,0]') limit 3;
select id, match(body) against('needle') as s from t_ft2_hnsw order by l2_distance(v,'[0,0,0]') limit 3;
select id, match(body) against('needle') as s from t_ref_ft2 order by l2_distance(v,'[0,0,0]') limit 3;

create table query_vectors(name varchar(10) primary key, v vecf32(3) not null);
insert into query_vectors values ('lo', '[0,0,0]'), ('hi', '[100,101,102]');

-- query vector from a single-row provider, ft + ivfflat
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
explain select d.id from t_ft_ivfflat d join query_vectors q on q.name = 'hi' where match(d.body) against('needle') order by l2_distance(d.v, q.v) limit 3;
select d.id from t_ft_ivfflat d join query_vectors q on q.name = 'hi' where match(d.body) against('needle') order by l2_distance(d.v, q.v) limit 3;
select d.id from t_ref_ft d join query_vectors q on q.name = 'hi' where match(d.body) against('needle') order by l2_distance(d.v, q.v) limit 3;
-- query vector from a single-row provider, ft2 + ivfflat
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
explain select d.id from t_ft2_ivfflat d join query_vectors q on q.name = 'hi' where match(d.body) against('needle') order by l2_distance(d.v, q.v) limit 3;
select d.id from t_ft2_ivfflat d join query_vectors q on q.name = 'hi' where match(d.body) against('needle') order by l2_distance(d.v, q.v) limit 3;
select d.id from t_ref_ft2 d join query_vectors q on q.name = 'hi' where match(d.body) against('needle') order by l2_distance(d.v, q.v) limit 3;
-- query vector from a single-row provider, ft + hnsw
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
explain select d.id from t_ft_hnsw d join query_vectors q on q.name = 'hi' where match(d.body) against('needle') order by l2_distance(d.v, q.v) limit 3;
select d.id from t_ft_hnsw d join query_vectors q on q.name = 'hi' where match(d.body) against('needle') order by l2_distance(d.v, q.v) limit 3;
select d.id from t_ref_ft d join query_vectors q on q.name = 'hi' where match(d.body) against('needle') order by l2_distance(d.v, q.v) limit 3;
-- query vector from a single-row provider, ft2 + hnsw
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
explain select d.id from t_ft2_hnsw d join query_vectors q on q.name = 'hi' where match(d.body) against('needle') order by l2_distance(d.v, q.v) limit 3;
select d.id from t_ft2_hnsw d join query_vectors q on q.name = 'hi' where match(d.body) against('needle') order by l2_distance(d.v, q.v) limit 3;
select d.id from t_ref_ft2 d join query_vectors q on q.name = 'hi' where match(d.body) against('needle') order by l2_distance(d.v, q.v) limit 3;

create table meta(id bigint primary key, grp int);
insert into meta select result, result % 2 from generate_series(1, 200) g;

-- Top-K over a join with another table: ivfflat uses its vector index
-- @separator:table
-- @regex("Vector Index Scan on", true)
explain select d.id from t_ft_ivfflat d join meta m on m.id = d.id order by l2_distance(d.v,'[0,0,0]') limit 3;
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
explain select d.id from t_ft_ivfflat d join meta m on m.id = d.id where match(d.body) against('needle') order by l2_distance(d.v,'[0,0,0]') limit 3;
-- Top-K over a join with another table: hnsw searches only the joined keys (PRE), with or without a MATCH
-- @separator:table
-- @regex("Vector Index Scan on", true)
-- @regex("Join Type: SEMI", true)
explain select d.id from t_ft_hnsw d join meta m on m.id = d.id order by l2_distance(d.v,'[0,0,0]') limit 3;
select d.id from t_ft_hnsw d join meta m on m.id = d.id order by l2_distance(d.v,'[0,0,0]') limit 3;
select d.id from t_ref_ft d join meta m on m.id = d.id order by l2_distance(d.v,'[0,0,0]') limit 3;
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
-- @regex("Join Type: SEMI", true)
explain select d.id from t_ft_hnsw d join meta m on m.id = d.id where match(d.body) against('needle') order by l2_distance(d.v,'[0,0,0]') limit 3;
select d.id from t_ft_hnsw d join meta m on m.id = d.id where match(d.body) against('needle') order by l2_distance(d.v,'[0,0,0]') limit 3;
select d.id from t_ref_ft d join meta m on m.id = d.id where match(d.body) against('needle') order by l2_distance(d.v,'[0,0,0]') limit 3;

-- rank mode clause: ivfflat mode=pre adds a membership join, mode=post does not
-- @separator:table
-- @regex("Join Type: SEMI", true)
explain select id from t_ft_ivfflat where tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=pre';
-- @separator:table
-- @regex("Join Type: SEMI", false)
-- @regex("Vector Index Scan on", true)
explain select id from t_ft_ivfflat where tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=post';
-- rank mode clause: hnsw mode=pre adds a membership join and returns the exact rows;
-- mode=auto returns the same rows; mode=post and no clause plan and return the same
-- @separator:table
-- @regex("Join Type: SEMI", true)
-- @regex("Vector Index Scan on", true)
explain select id from t_ft_hnsw where tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=pre';
select id from t_ft_hnsw where tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=pre';
select id from t_ref_ft where tag = 1 order by l2_distance(v,'[0,0,0]') limit 3;
select id from t_ft_hnsw where tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=auto';
-- @separator:table
-- @regex("Join Type: SEMI", false)
-- @regex("Vector Index Scan on", true)
explain select id from t_ft_hnsw where tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=post';
select (select group_concat(id order by id) from (select id from t_ft_hnsw where tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=post') x) = (select group_concat(id order by id) from (select id from t_ft_hnsw where tag = 1 order by l2_distance(v,'[0,0,0]') limit 3) x) as same_post;

-- ---------------- through a view, a derived table and a CTE (#31718) ----------------
-- each form returns the rows of the base table; with the distance projected, the rows and
-- distances of t_ref_*, which sorts exactly
create view v_ft_ivfflat as select * from t_ft_ivfflat;
create view v_ft2_hnsw as select * from t_ft2_hnsw;
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
explain select id from v_ft_ivfflat where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=pre';
select (select group_concat(id order by id) from (select id from v_ft_ivfflat where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=pre') x) = (select group_concat(id order by id) from (select id from t_ft_ivfflat where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=pre') x) as same_view, (select group_concat(id order by id) from (select id from (select * from t_ft_ivfflat) d where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=pre') x) = (select group_concat(id order by id) from (select id from t_ft_ivfflat where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=pre') x) as same_derived, (select group_concat(id order by id) from (with d as (select * from t_ft_ivfflat) select id from d where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=pre') x) = (select group_concat(id order by id) from (select id from t_ft_ivfflat where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=pre') x) as same_cte;
select (select group_concat(id order by id) from (select id from v_ft_ivfflat where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=post') x) = (select group_concat(id order by id) from (select id from t_ft_ivfflat where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=post') x) as same_view, (select group_concat(id order by id) from (select id from (select * from t_ft_ivfflat) d where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=post') x) = (select group_concat(id order by id) from (select id from t_ft_ivfflat where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=post') x) as same_derived, (select group_concat(id order by id) from (with d as (select * from t_ft_ivfflat) select id from d where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=post') x) = (select group_concat(id order by id) from (select id from t_ft_ivfflat where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=post') x) as same_cte;
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
explain select id from v_ft2_hnsw where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=pre';
select (select group_concat(id order by id) from (select id from v_ft2_hnsw where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=pre') x) = (select group_concat(id order by id) from (select id from t_ft2_hnsw where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=pre') x) as same_view, (select group_concat(id order by id) from (select id from (select * from t_ft2_hnsw) d where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=pre') x) = (select group_concat(id order by id) from (select id from t_ft2_hnsw where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=pre') x) as same_derived, (select group_concat(id order by id) from (with d as (select * from t_ft2_hnsw) select id from d where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=pre') x) = (select group_concat(id order by id) from (select id from t_ft2_hnsw where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=pre') x) as same_cte;
select (select group_concat(id order by id) from (select id from v_ft2_hnsw where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=post') x) = (select group_concat(id order by id) from (select id from t_ft2_hnsw where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=post') x) as same_view, (select group_concat(id order by id) from (select id from (select * from t_ft2_hnsw) d where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=post') x) = (select group_concat(id order by id) from (select id from t_ft2_hnsw where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=post') x) as same_derived, (select group_concat(id order by id) from (with d as (select * from t_ft2_hnsw) select id from d where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=post') x) = (select group_concat(id order by id) from (select id from t_ft2_hnsw where match(body) against('needle') and tag = 1 order by l2_distance(v,'[0,0,0]') limit 3 by rank with option 'mode=post') x) as same_cte;
select (select group_concat(concat(id, ':', round(d, 4)) order by id) from (select id, l2_distance(v,'[0,0,0]') d from v_ft_ivfflat where match(body) against('needle') and tag = 1 order by d limit 3 by rank with option 'mode=pre') x) = (select group_concat(concat(id, ':', round(d, 4)) order by id) from (select id, l2_distance(v,'[0,0,0]') d from t_ft_ivfflat where match(body) against('needle') and tag = 1 order by d limit 3 by rank with option 'mode=pre') x) as same_view_distance, (select group_concat(concat(id, ':', round(d, 4)) order by id) from (select id, l2_distance(v,'[0,0,0]') d from (select * from t_ft_ivfflat) d2 where match(body) against('needle') and tag = 1 order by d limit 3 by rank with option 'mode=pre') x) = (select group_concat(concat(id, ':', round(d, 4)) order by id) from (select id, l2_distance(v,'[0,0,0]') d from t_ft_ivfflat where match(body) against('needle') and tag = 1 order by d limit 3 by rank with option 'mode=pre') x) as same_derived_distance;
select (select group_concat(concat(id, ':', round(d, 4)) order by id) from (select id, l2_distance(v,'[0,0,0]') d from v_ft2_hnsw where match(body) against('needle') and tag = 1 order by d limit 3 by rank with option 'mode=pre') x) = (select group_concat(concat(id, ':', round(d, 4)) order by id) from (select id, l2_distance(v,'[0,0,0]') d from t_ft2_hnsw where match(body) against('needle') and tag = 1 order by d limit 3 by rank with option 'mode=pre') x) as same_view_distance, (select group_concat(concat(id, ':', round(d, 4)) order by id) from (select id, l2_distance(v,'[0,0,0]') d from (select * from t_ft2_hnsw) d2 where match(body) against('needle') and tag = 1 order by d limit 3 by rank with option 'mode=pre') x) = (select group_concat(concat(id, ':', round(d, 4)) order by id) from (select id, l2_distance(v,'[0,0,0]') d from t_ft2_hnsw where match(body) against('needle') and tag = 1 order by d limit 3 by rank with option 'mode=pre') x) as same_derived_distance;
select (select group_concat(concat(id, ':', round(d, 4)) order by id) from (select id, l2_distance(v,'[0,0,0]') d from v_ft_ivfflat where match(body) against('needle') and tag = 1 order by d limit 3 by rank with option 'mode=pre') x) = (select group_concat(concat(id, ':', round(d, 4)) order by id) from (select id, l2_distance(v,'[0,0,0]') d from t_ref_ft where match(body) against('needle') and tag = 1 order by d limit 3 by rank with option 'mode=pre') x) as same_as_exact;
select (select group_concat(concat(id, ':', round(d, 4)) order by id) from (select id, l2_distance(v,'[0,0,0]') d from v_ft2_hnsw where match(body) against('needle') and tag = 1 order by d limit 3 by rank with option 'mode=pre') x) = (select group_concat(concat(id, ':', round(d, 4)) order by id) from (select id, l2_distance(v,'[0,0,0]') d from t_ref_ft2 where match(body) against('needle') and tag = 1 order by d limit 3 by rank with option 'mode=pre') x) as same_as_exact;
drop view v_ft_ivfflat;
drop view v_ft2_hnsw;

-- the search table functions are not callable from SQL
select * from hnsw_search('{}', '{}', '[0,0,0]');
select * from ivfpq_search('{}', '{}', '[0,0,0]');
select * from cagra_search('{}', '{}', '[0,0,0]');
select * from fulltext2_search('{}', '{}', 'needle', 0);
select * from fulltext_index_scan('{}', 'src', 'src', 'needle', 0);

drop database hybrid_ft_vec;
set experimental_fulltext_index = 0;
set experimental_fulltext2_index = 0;
set experimental_hnsw_index = 0;
set experimental_ivf_index = 0;
