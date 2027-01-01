-- #36319: an independent projected MATCH must retain an executable exact-sort plan
-- when a fulltext-filtered HNSW Top-K cannot rewrite that expression. Covered
-- same-term and both-terms MATCHes keep their vector plans. Results and scores
-- match the before/force/after controls exactly, including the existing
-- projection-only zero-score-row behavior on the five-row boundary control.
drop database if exists meow_36319_vector_score;
create database meow_36319_vector_score;
use meow_36319_vector_score;
set experimental_fulltext_index = 1;
set experimental_fulltext2_index = 1;
set experimental_hnsw_index = 1;

create table t_ft(id bigint primary key, body text, v vecf32(2) not null);
create table t_ft2(id bigint primary key, body text, v vecf32(2) not null);
insert into t_ft values
 (1,'needle special','[1,0]'),(2,'needle special story','[2,0]'),
 (3,'plain story','[3,0]'),(4,'special story','[4,0]');
insert into t_ft2 select * from t_ft;
create fulltext index fi on t_ft(body);
create fulltext2 index fi on t_ft2(body) with parser ngram;

-- classic fulltext: before HNSW
select id, match(body) against('special') as score from t_ft
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 2;
create index vi using hnsw on t_ft(v);
-- independent SELECT score: exact sort, no vector scan
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", false)
explain select id, match(body) against('special') as score from t_ft
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 2;
select id, match(body) against('special') as score from t_ft
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 2;
select id, match(body) against('special') as score from t_ft
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 2
 by rank with option 'mode=force';
-- WHERE-only needle filtering remains index-eligible and exact
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
-- @regex("Join Type: SEMI", true)
explain select id from t_ft where match(body) against('needle')
 order by l2_distance(v,'[0,0]') limit 2;
select id from t_ft where match(body) against('needle')
 order by l2_distance(v,'[0,0]') limit 2;
-- same-term score remains index-eligible
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
explain select id, match(body) against('needle') as score from t_ft
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 2;
select id, match(body) against('needle') as score from t_ft
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 2;
-- both terms covered by WHERE remain index-eligible
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
explain select id, match(body) against('special') as score from t_ft
 where match(body) against('needle') and match(body) against('special')
 order by l2_distance(v,'[0,0]') limit 2;
select id, match(body) against('special') as score from t_ft
 where match(body) against('needle') and match(body) against('special')
 order by l2_distance(v,'[0,0]') limit 2;
-- one covered and one independent projection still require exact fallback
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", false)
explain select id, match(body) against('needle') as covered_score,
 match(body) against('special') as independent_score from t_ft
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 2;
select id, match(body) against('needle') as covered_score,
 match(body) against('special') as independent_score from t_ft
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 2;
-- unrelated vector Top-K is unchanged
-- @separator:table
-- @regex("Fulltext Index Scan on", false)
-- @regex("Vector Index Scan on", true)
explain select id from t_ft order by l2_distance(v,'[0,0]') limit 2;
select id from t_ft order by l2_distance(v,'[0,0]') limit 2;
-- nested independent score
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", false)
explain select id, round(match(body) against('special'), 9) as score from t_ft
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 2;
select id, round(match(body) against('special'), 9) as score from t_ft
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 2;
-- boolean-mode WHERE with independent natural-language projection
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", false)
explain select id, match(body) against('special') as score from t_ft
 where match(body) against('needle' in boolean mode) order by l2_distance(v,'[0,0]') limit 2;
select id, match(body) against('special') as score from t_ft
 where match(body) against('needle' in boolean mode) order by l2_distance(v,'[0,0]') limit 2;
-- LIMIT/OFFSET of the MATCH's own SELECT retains exact ordering
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", false)
explain select id, match(body) against('special') as score from t_ft
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 1 offset 1;
select id, match(body) against('special') as score from t_ft
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 1 offset 1;
drop index vi on t_ft;
-- after HNSW
select id, match(body) against('special') as score from t_ft
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 2;
-- five-row boundary: one needle row has no projected term; compare exact controls
insert into t_ft values (5,'needle only','[0,0]');
select id, match(body) against('special') as score from t_ft
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 3;
create index vi using hnsw on t_ft(v);
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", false)
explain select id, match(body) against('special') as score from t_ft
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 3;
select id, match(body) against('special') as score from t_ft
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 3;
select id, match(body) against('special') as score from t_ft
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 3
 by rank with option 'mode=force';
drop index vi on t_ft;

-- FULLTEXT2 ngram: before HNSW
select id, match(body) against('special') as score from t_ft2
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 2;
create index vi using hnsw on t_ft2(v);
-- independent SELECT score: exact sort, no vector scan
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", false)
explain select id, match(body) against('special') as score from t_ft2
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 2;
select id, match(body) against('special') as score from t_ft2
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 2;
select id, match(body) against('special') as score from t_ft2
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 2
 by rank with option 'mode=force';
-- WHERE-only needle filtering remains index-eligible and exact
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
-- @regex("Join Type: SEMI", true)
explain select id from t_ft2 where match(body) against('needle')
 order by l2_distance(v,'[0,0]') limit 2;
select id from t_ft2 where match(body) against('needle')
 order by l2_distance(v,'[0,0]') limit 2;
-- same-term score remains index-eligible
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
explain select id, match(body) against('needle') as score from t_ft2
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 2;
select id, match(body) against('needle') as score from t_ft2
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 2;
-- both terms covered by WHERE remain index-eligible
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", true)
explain select id, match(body) against('special') as score from t_ft2
 where match(body) against('needle') and match(body) against('special')
 order by l2_distance(v,'[0,0]') limit 2;
select id, match(body) against('special') as score from t_ft2
 where match(body) against('needle') and match(body) against('special')
 order by l2_distance(v,'[0,0]') limit 2;
-- one covered and one independent projection still require exact fallback
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", false)
explain select id, match(body) against('needle') as covered_score,
 match(body) against('special') as independent_score from t_ft2
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 2;
select id, match(body) against('needle') as covered_score,
 match(body) against('special') as independent_score from t_ft2
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 2;
-- unrelated vector Top-K is unchanged
-- @separator:table
-- @regex("Fulltext Index Scan on", false)
-- @regex("Vector Index Scan on", true)
explain select id from t_ft2 order by l2_distance(v,'[0,0]') limit 2;
select id from t_ft2 order by l2_distance(v,'[0,0]') limit 2;
-- nested independent score
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", false)
explain select id, round(match(body) against('special'), 9) as score from t_ft2
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 2;
select id, round(match(body) against('special'), 9) as score from t_ft2
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 2;
-- boolean-mode WHERE with independent natural-language projection
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", false)
explain select id, match(body) against('special') as score from t_ft2
 where match(body) against('needle' in boolean mode) order by l2_distance(v,'[0,0]') limit 2;
select id, match(body) against('special') as score from t_ft2
 where match(body) against('needle' in boolean mode) order by l2_distance(v,'[0,0]') limit 2;
-- LIMIT/OFFSET of the MATCH's own SELECT retains exact ordering
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", false)
explain select id, match(body) against('special') as score from t_ft2
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 1 offset 1;
select id, match(body) against('special') as score from t_ft2
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 1 offset 1;
drop index vi on t_ft2;
-- after HNSW
select id, match(body) against('special') as score from t_ft2
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 2;
-- five-row boundary: one needle row has no projected term; compare exact controls
-- Build a fresh index over all five rows so scoring never races the CDC tail.
drop index fi on t_ft2;
insert into t_ft2 values (5,'needle only','[0,0]');
create fulltext2 index fi on t_ft2(body) with parser ngram;
select id, match(body) against('special') as score from t_ft2
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 3;
create index vi using hnsw on t_ft2(v);
-- @separator:table
-- @regex("Fulltext Index Scan on", true)
-- @regex("Vector Index Scan on", false)
explain select id, match(body) against('special') as score from t_ft2
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 3;
select id, match(body) against('special') as score from t_ft2
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 3;
select id, match(body) against('special') as score from t_ft2
 where match(body) against('needle') order by l2_distance(v,'[0,0]') limit 3
 by rank with option 'mode=force';
drop index vi on t_ft2;

drop database meow_36319_vector_score;
set experimental_fulltext_index = 0;
set experimental_fulltext2_index = 0;
set experimental_hnsw_index = 0;
