-- Adding a document without 'special' changes BM25 corpus statistics but not
-- the matching postings. Both the CDC tail and a fresh build must reflect it.
set @saved_ft2_score = @@experimental_fulltext2_index;
set experimental_fulltext2_index = 1;
drop database if exists ft2_cdc_score;
create database ft2_cdc_score;
use ft2_cdc_score;
create table docs (id bigint primary key, body text);
insert into docs values (1,'needle special'),(2,'needle special story'),(3,'plain story'),(4,'special story');
create fulltext2 index fi on docs(body) with parser ngram;
insert into docs values (5,'needle only');

-- Wait for the only index job before the first MATCH so no CN caches the old corpus.
set @dml_ns = cast(unix_timestamp(now(6)) * 1000000000 as unsigned);
-- @wait_expect(1, 60)
select min(cast(substring_index(watermark, '-', 1) as unsigned)) >= @dml_ns as ready
from mo_catalog.mo_iscp_log
where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'docs')
and drop_at is null;

select id from docs where match(body) against('needle') order by id;
select id, match(body) against('special') as score from docs where match(body) against('special') order by id;
alter table docs alter reindex fi fulltext2 force_sync;
select id, match(body) against('special') as score from docs where match(body) against('special') order by id;
drop database ft2_cdc_score;
set experimental_fulltext2_index = @saved_ft2_score;
