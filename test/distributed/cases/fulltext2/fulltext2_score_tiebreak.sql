-- #34344: ORDER BY score DESC, <key> LIMIT must pick among score ties by the second key.
-- Every row ties on score here, so a search bounded to LIMIT candidates would return an
-- arbitrary row instead of the smallest id.
set experimental_fulltext2_index = 1;
drop database if exists fulltext2_score_tiebreak;
create database fulltext2_score_tiebreak;
use fulltext2_score_tiebreak;
create table t (id bigint primary key, body text not null, g int);
insert into t select result, if(result % 11 = 0, repeat('alpha gap beta ', result % 9 + 1), concat(repeat('alpha beta ', result % 9 + 1), repeat('extra ', result + 1))), result % 3 from generate_series(1, 60) x;
create fulltext2 index ft on t (body) max_index_capacity 8;
set ft2_relevancy_algorithm = 'BM25';

select id from t where match(body) against('+"alpha"' in boolean mode) order by match(body) against('+"alpha"' in boolean mode) desc, id asc limit 1;
select id from t where match(body) against('+"alpha"' in boolean mode) order by match(body) against('+"alpha"' in boolean mode) desc, id asc limit 3;
select id from t where match(body) against('+"alpha"' in boolean mode) order by match(body) against('+"alpha"' in boolean mode) desc, id asc limit 2 offset 1;
select id from t where match(body) against('+"alpha"' in boolean mode) order by match(body) against('+"alpha"' in boolean mode) desc, id desc limit 2;
drop database fulltext2_score_tiebreak;
