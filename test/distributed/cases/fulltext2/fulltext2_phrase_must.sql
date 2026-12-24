-- FULLTEXT2 search acceptance coverage for #27155 and #27245.
-- Assert terminal semantics and ranked Candidate Limit pushdown. Package
-- tests also check typed routing, score bits, and liveness.
set experimental_fulltext2_index = 1;
drop database if exists fulltext2_phrase_must;
create database fulltext2_phrase_must;
use fulltext2_phrase_must;

create table docs (
    id bigint primary key,
    body text not null,
    category varchar(20) not null,
    status int not null
);
insert into docs values
(1, 'quick brown fox', 'tech', 1),
(2, 'brown quick fox', 'tech', 1),
(3, 'quick red fox', 'tech', 0),
(4, 'quick brown dog', 'tech', 1),
(5, 'quick brown fox quick brown fox', 'ops', 1),
(6, 'fox quick brown', 'tech', 1),
(7, 'quick dog brown fox', 'tech', 1),
(8, 'quick fox', 'tech', 1),
(9, 'sleepy owl', 'ops', 1);
create fulltext2 index ft on docs (body) include (category, status);

-- #27155: ordered contiguous phrase, reversed/non-adjacent controls, repeated
-- phrase occurrences, and an absent-term empty intersection.
select id from docs where match(body) against('quick brown') order by id;
select id from docs where match(body) against('brown quick') order by id;
select id from docs where match(body) against('quick brown fox') order by id;
select id from docs where match(body) against('quick brown fox quick') order by id;
select id from docs where match(body) against('quick red') order by id;
select id from docs where match(body) against('quick missing') order by id;
select id from docs where match(body) against('quick') order by id;

-- #27245: atomic pure-MUST with duplicate and missing terms, plus terminal
-- WHERE/INCLUDE filters. The projected INCLUDE columns make the filter result
-- observable at the SQL boundary.
select id from docs where match(body) against('+quick +fox' in boolean mode) order by id;
select id from docs where match(body) against('+quick +quick +fox' in boolean mode) order by id;
select id from docs where match(body) against('+quick +missing' in boolean mode) order by id;
select id from docs where match(body) against('qui*' in boolean mode) order by id;
-- @separator:table
select id, category, status from docs where match(body) against('+quick +fox' in boolean mode) and category = 'tech' and status = 1 order by id;
-- @separator:table
select id, category, status from docs where match(body) against('+quick +fox' in boolean mode) and status = 0 order by id;
-- The LIMIT covers all five qualifying rows; the runner compares the full
-- unordered result set while preserving the no-ORDER-BY execution shape.
-- @separator:table
select id, category, status from docs where match(body) against('+quick +fox' in boolean mode) and category = 'tech' and status = 1 limit 5;

-- Complex Boolean controls must keep the existing evaluator: MUST-NOT,
-- group, phrase, and SHOULD/ADJUST all have terminal result assertions.
select id from docs where match(body) against('+quick -fox' in boolean mode) order by id;
select id from docs where match(body) against('+(quick brown) +fox' in boolean mode) order by id;
select id from docs where match(body) against('+quick "brown fox"' in boolean mode) order by id;
select id from docs where match(body) against('+quick +"brown fox"' in boolean mode) order by id;
select id from docs where match(body) against('+quick brown' in boolean mode) order by id;
select id from docs where match(body) against('+quick ~fox' in boolean mode) order by id;

-- The scorer may change, but pure-MUST membership is stable under both modes.
set ft2_relevancy_algorithm = 'TF-IDF';
select id from docs where match(body) against('+quick +fox' in boolean mode) and category = 'tech' order by id;
set ft2_relevancy_algorithm = 'BM25';
select id from docs where match(body) against('+quick +fox' in boolean mode) and category = 'tech' order by id;

-- Rank the conjunction of a term and a phrase. The fourth match (10)
-- has a longer document and loses to the tie between 1 and 6. The
-- exhaustive control intersects two unbounded, single-clause SQL scans
-- of the same index generation and adds their scores in FLOAT precision.
insert into docs values (10, 'quick brown fox jumps across the valley and over the hill', 'tech', 1);
alter table docs alter reindex ft fulltext2 force_sync;

with fox as (select id, match(body) against('+fox' in boolean mode) as score from docs where match(body) against('+fox' in boolean mode)), phrase as (select id, match(body) against('+"quick brown"' in boolean mode) as score from docs where match(body) against('+"quick brown"' in boolean mode)), exhaustive as (select fox.id, cast(fox.score + phrase.score as float) as score from fox join phrase on fox.id = phrase.id) select count(*) as qualifying, count(distinct score) as distinct_scores, sum(case when id in (1, 6) and score = (select score from exhaustive where id = 1) then 1 else 0 end) as tied from exhaustive;
-- @separator:table
-- @regex("Candidate Limit",false)
explain with fox as (select id, match(body) against('+fox' in boolean mode) as score from docs where match(body) against('+fox' in boolean mode)), phrase as (select id, match(body) against('+"quick brown"' in boolean mode) as score from docs where match(body) against('+"quick brown"' in boolean mode)), exhaustive as (select fox.id, cast(fox.score + phrase.score as float) as score from fox join phrase on fox.id = phrase.id), ranked as (select id, match(body) against('+fox +"quick brown"' in boolean mode) as score from docs where match(body) against('+fox +"quick brown"' in boolean mode) order by score desc, id limit 3) select ranked.id, ranked.score = exhaustive.score as same_score from ranked left join exhaustive on ranked.id = exhaustive.id order by ranked.id;
with fox as (select id, match(body) against('+fox' in boolean mode) as score from docs where match(body) against('+fox' in boolean mode)), phrase as (select id, match(body) against('+"quick brown"' in boolean mode) as score from docs where match(body) against('+"quick brown"' in boolean mode)), exhaustive as (select fox.id, cast(fox.score + phrase.score as float) as score from fox join phrase on fox.id = phrase.id), ranked as (select id, match(body) against('+fox +"quick brown"' in boolean mode) as score from docs where match(body) against('+fox +"quick brown"' in boolean mode) order by score desc, id limit 3) select ranked.id, ranked.score = exhaustive.score as same_score from ranked left join exhaustive on ranked.id = exhaustive.id order by ranked.id;

-- Competitive short CJK queries under ngram. Different document lengths
-- separate the scores at LIMIT 2. Row 1 would lead the unfiltered conjunction,
-- so its exclusion checks that the numeric INCLUDE WHERE runs before top-k.
create table cjk_docs (id bigint primary key, body text not null, status int not null);
insert into cjk_docs values (1, '北京市 上海市 cloud', 0), (2, '北京市 上海市 cloud one two', 1), (3, '北京市 上海市 one two three four five', 1), (4, '北京市 上海市 cloud one two three four five six seven eight', 1), (5, '北京市 cloud one two three four', 1), (6, '北京市 mixed solo one two three four five six', 1), (7, '北京市 cloud one two three four five six seven eight nine ten eleven', 1), (8, '上海市 cloud', 1), (9, 'filler', 1), (10, '北京市 away one two three four five six seven eight nine ten eleven twelve thirteen', 0);
create fulltext2 index cjk_ft on cjk_docs (body) include (status) with parser ngram;

-- A secondary id key decides cutoff ties, so the scan cannot cap candidates (#34344).
-- Rank by score alone in the bounded branch to exercise CJK top-k. The exhaustive
-- window keeps its id tie-breaker and checks the returned PKs and scores.
-- @separator:table
-- @regex("Fulltext Index Scan on cjk_ft",true)
-- @regex("Candidate Limit",false)
explain select id, match(body) against('+北京' in boolean mode) as score from cjk_docs where match(body) against('+北京' in boolean mode) order by score desc, id limit 2;
-- @separator:table
-- @regex("Candidate Limit: 2",true)
explain with unbounded as (select id, match(body) against('+北京' in boolean mode) as score from cjk_docs where match(body) against('+北京' in boolean mode)), exhaustive as (select id, score, row_number() over (order by score desc, id) as pos, count(*) over () as qualifying from unbounded), ranked as (select id, match(body) against('+北京' in boolean mode) as score from cjk_docs where match(body) against('+北京' in boolean mode) order by score desc limit 2) select ranked.id, exhaustive.qualifying, ranked.score = exhaustive.score and exhaustive.pos <= 2 as same_score from ranked left join exhaustive on ranked.id = exhaustive.id order by ranked.id;
-- @separator:table
with unbounded as (select id, match(body) against('+北京' in boolean mode) as score from cjk_docs where match(body) against('+北京' in boolean mode)), exhaustive as (select id, score, row_number() over (order by score desc, id) as pos, count(*) over () as qualifying from unbounded), ranked as (select id, match(body) against('+北京' in boolean mode) as score from cjk_docs where match(body) against('+北京' in boolean mode) order by score desc limit 2) select ranked.id, exhaustive.qualifying, ranked.score = exhaustive.score and exhaustive.pos <= 2 as same_score from ranked left join exhaustive on ranked.id = exhaustive.id order by ranked.id;

-- @separator:table
-- @regex("Fulltext Index Scan on cjk_ft",true)
-- @regex("Candidate Limit",false)
explain select id, status, match(body) against('+北京 +上海' in boolean mode) as score from cjk_docs where match(body) against('+北京 +上海' in boolean mode) and status = 1 order by score desc, id limit 2;
-- @separator:table
-- @regex("Candidate Limit: 2",true)
explain with unbounded as (select id, status, match(body) against('+北京 +上海' in boolean mode) as score from cjk_docs where match(body) against('+北京 +上海' in boolean mode)), exhaustive as (select id, score, row_number() over (order by score desc, id) as pos, count(*) over () as qualifying from unbounded where status = 1), ranked as (select id, status, match(body) against('+北京 +上海' in boolean mode) as score from cjk_docs where match(body) against('+北京 +上海' in boolean mode) and status = 1 order by score desc limit 2) select ranked.id, exhaustive.qualifying, ranked.score = exhaustive.score and exhaustive.pos <= 2 as same_score, ranked.status from ranked left join exhaustive on ranked.id = exhaustive.id order by ranked.id;
-- @separator:table
with unbounded as (select id, status, match(body) against('+北京 +上海' in boolean mode) as score from cjk_docs where match(body) against('+北京 +上海' in boolean mode)), exhaustive as (select id, score, row_number() over (order by score desc, id) as pos, count(*) over () as qualifying from unbounded where status = 1), ranked as (select id, status, match(body) against('+北京 +上海' in boolean mode) as score from cjk_docs where match(body) against('+北京 +上海' in boolean mode) and status = 1 order by score desc limit 2) select ranked.id, exhaustive.qualifying, ranked.score = exhaustive.score and exhaustive.pos <= 2 as same_score, ranked.status from ranked left join exhaustive on ranked.id = exhaustive.id order by ranked.id;

-- @separator:table
-- @regex("Fulltext Index Scan on cjk_ft",true)
-- @regex("Candidate Limit",false)
explain select id, match(body) against('+北京 +cloud' in boolean mode) as score from cjk_docs where match(body) against('+北京 +cloud' in boolean mode) order by score desc, id limit 2;
-- @separator:table
-- @regex("Candidate Limit: 2",true)
explain with unbounded as (select id, match(body) against('+北京 +cloud' in boolean mode) as score from cjk_docs where match(body) against('+北京 +cloud' in boolean mode)), exhaustive as (select id, score, row_number() over (order by score desc, id) as pos, count(*) over () as qualifying from unbounded), ranked as (select id, match(body) against('+北京 +cloud' in boolean mode) as score from cjk_docs where match(body) against('+北京 +cloud' in boolean mode) order by score desc limit 2) select ranked.id, exhaustive.qualifying, ranked.score = exhaustive.score and exhaustive.pos <= 2 as same_score from ranked left join exhaustive on ranked.id = exhaustive.id order by ranked.id;
-- @separator:table
with unbounded as (select id, match(body) against('+北京 +cloud' in boolean mode) as score from cjk_docs where match(body) against('+北京 +cloud' in boolean mode)), exhaustive as (select id, score, row_number() over (order by score desc, id) as pos, count(*) over () as qualifying from unbounded), ranked as (select id, match(body) against('+北京 +cloud' in boolean mode) as score from cjk_docs where match(body) against('+北京 +cloud' in boolean mode) order by score desc limit 2) select ranked.id, exhaustive.qualifying, ranked.score = exhaustive.score and exhaustive.pos <= 2 as same_score from ranked left join exhaustive on ranked.id = exhaustive.id order by ranked.id;

-- @separator:table
-- @regex("Fulltext Index Scan on cjk_ft",true)
-- @regex("Candidate Limit",false)
explain select id, match(body) against('+北京 -上海' in boolean mode) as score from cjk_docs where match(body) against('+北京 -上海' in boolean mode) order by score desc, id limit 2;
-- @separator:table
-- @regex("Candidate Limit: 2",true)
explain with unbounded as (select id, match(body) against('+北京 -上海' in boolean mode) as score from cjk_docs where match(body) against('+北京 -上海' in boolean mode)), exhaustive as (select id, score, row_number() over (order by score desc, id) as pos, count(*) over () as qualifying from unbounded), ranked as (select id, match(body) against('+北京 -上海' in boolean mode) as score from cjk_docs where match(body) against('+北京 -上海' in boolean mode) order by score desc limit 2) select ranked.id, exhaustive.qualifying, ranked.score = exhaustive.score and exhaustive.pos <= 2 as same_score from ranked left join exhaustive on ranked.id = exhaustive.id order by ranked.id;
-- @separator:table
with unbounded as (select id, match(body) against('+北京 -上海' in boolean mode) as score from cjk_docs where match(body) against('+北京 -上海' in boolean mode)), exhaustive as (select id, score, row_number() over (order by score desc, id) as pos, count(*) over () as qualifying from unbounded), ranked as (select id, match(body) against('+北京 -上海' in boolean mode) as score from cjk_docs where match(body) against('+北京 -上海' in boolean mode) order by score desc limit 2) select ranked.id, exhaustive.qualifying, ranked.score = exhaustive.score and exhaustive.pos <= 2 as same_score from ranked left join exhaustive on ranked.id = exhaustive.id order by ranked.id;

set fulltext2_threads_search = 4;
create table parallel_docs (id bigint primary key, body text not null, category varchar(20) not null, status int not null);
insert into parallel_docs values
(1, 'alpha alpha beta beta 机器学习 机器学习 深度学习 深度学习', 'tech', 1),
(2, 'alpha beta 机器学习 深度学习', 'tech', 1),
(3, 'alpha beta 机器学习 深度学习 extra words', 'tech', 1),
(4, 'alpha beta 机器学习 深度学习 longer text with more extra words', 'tech', 1),
(5, 'alpha beta gamma 机器学习 深度学习 extra', 'tech', 1),
(6, 'alpha beta 机器学习 深度学习', 'ops', 1),
(7, 'alpha beta 机器学习 深度学习', 'tech', 0),
(8, 'alpha gamma 学习机器 学习深度', 'tech', 1),
(9, 'beta gamma independent', 'tech', 1);
create fulltext2 index parallel_ft on parallel_docs(body) include(category, status) max_index_capacity 2;
set @ft2_storage = (select distinct index_table_name from mo_catalog.mo_indexes where name = 'parallel_ft' and algo_table_type = 'ftv2_index' and table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'parallel_docs'));
set @ft2_segment_sql = concat('select count(distinct index_id) as base_segments from `', @ft2_storage, '` where tag = 0');
prepare ft2_segments from @ft2_segment_sql;
execute ft2_segments;
deallocate prepare ft2_segments;

-- @separator:table
select id, category, status, match(body) against('+alpha +beta' in boolean mode) as score
from parallel_docs where match(body) against('+alpha +beta' in boolean mode) and category = 'tech' and status = 1 order by id;
-- @separator:table
select id, category, status, match(body) against('+alpha +beta -gamma' in boolean mode) as score
from parallel_docs where match(body) against('+alpha +beta -gamma' in boolean mode) and category = 'tech' and status = 1 order by id;
-- @separator:table
select id, category, status, match(body) against('+机器学习 +深度学习' in boolean mode) as score
from parallel_docs where match(body) against('+机器学习 +深度学习' in boolean mode) and category = 'tech' and status = 1 order by id;

-- @separator:table
-- @regex("Candidate Limit: 2",true)
explain select id, match(body) against('+alpha +beta -gamma' in boolean mode) as score
from parallel_docs where match(body) against('+alpha +beta -gamma' in boolean mode) and category = 'tech' and status = 1
order by score desc limit 2;
with a as (
    select id, match(body) against('+alpha' in boolean mode) as score
    from parallel_docs where match(body) against('+alpha' in boolean mode) and category = 'tech' and status = 1
), b as (
    select id, match(body) against('+beta' in boolean mode) as score
    from parallel_docs where match(body) against('+beta' in boolean mode)
),
x as (select id from parallel_docs where match(body) against('+gamma' in boolean mode)),
exhaustive as (
    select a.id, cast(a.score + b.score as float) as score from a join b on a.id = b.id left join x on x.id = a.id where x.id is null
), expected as (
    select id, score from exhaustive order by score desc limit 2
), ranked as (
    select id, match(body) against('+alpha +beta -gamma' in boolean mode) as score
    from parallel_docs where match(body) against('+alpha +beta -gamma' in boolean mode) and category = 'tech' and status = 1
    order by score desc limit 2
)
select ranked.id, expected.id as expected_id, ranked.score = expected.score as same_score,
       (select count(*) from exhaustive) as qualifying
from ranked left join expected on expected.id = ranked.id order by ranked.id;

-- @separator:table
-- @regex("Candidate Limit: 2",true)
explain select id, match(body) against('+机器学习 +深度学习' in boolean mode) as score
from parallel_docs where match(body) against('+机器学习 +深度学习' in boolean mode) and category = 'tech' and status = 1
order by score desc limit 2;
with a as (
    select id, match(body) against('+机器学习' in boolean mode) as score
    from parallel_docs where match(body) against('+机器学习' in boolean mode) and category = 'tech' and status = 1
), b as (
    select id, match(body) against('+深度学习' in boolean mode) as score
    from parallel_docs where match(body) against('+深度学习' in boolean mode)
),
exhaustive as (
    select a.id, cast(a.score + b.score as float) as score from a join b on a.id = b.id
), expected as (
    select id, score from exhaustive order by score desc limit 2
), ranked as (
    select id, match(body) against('+机器学习 +深度学习' in boolean mode) as score
    from parallel_docs where match(body) against('+机器学习 +深度学习' in boolean mode) and category = 'tech' and status = 1
    order by score desc limit 2
)
select ranked.id, expected.id as expected_id, ranked.score = expected.score as same_score,
       (select count(*) from exhaustive) as qualifying
from ranked left join expected on expected.id = ranked.id order by ranked.id;

set fulltext2_threads_search = 0;

drop database fulltext2_phrase_must;
