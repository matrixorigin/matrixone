set @old_ft2_enabled = @@session.experimental_fulltext2_index;
set @old_ft2_algo = @@session.ft2_relevancy_algorithm;
set experimental_fulltext2_index = 1;
set ft2_relevancy_algorithm = 'BM25';

drop database if exists ft2_live_df;
create database ft2_live_df;
use ft2_live_df;

create table docs(id int primary key, body text);
insert into docs values (1,'beta'),(2,'alpha'),(3,'beta'),(4,'alpha'),(5,'alpha');
create fulltext2 index ft on docs(body);
delete from docs where id in (4, 5);

-- The base is built before the delete. Wait for the committed tombstone tail
-- before the first MATCH so the index loads both the base and the tombstones.
set @ft2_store = (
    select index_table_name from mo_catalog.mo_indexes
    where name = 'ft' and algo = 'fulltext2' and algo_table_type = 'ftv2_index'
      and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'docs')
);
set @ft2_wait_sql = concat(
    'select coalesce(max(chunk_id), -1) >= 0 as delete_ready from `', database(), '`.`', @ft2_store,
    '` where index_id = ''cdc_tail'' and tag = 1'
);
prepare ft2_wait_delete from @ft2_wait_sql;
-- @wait_expect(2, 120)
execute ft2_wait_delete;
deallocate prepare ft2_wait_delete;

-- @separator:table
-- @regex("Table Function on fulltext2_search", true)
explain select id, round(match(body) against('alpha beta' in bm25 mode), 5) as score
from docs where match(body) against('alpha beta' in bm25 mode) order by score desc, id;

-- Each live document has one token, so the score is log10(3 / live_df)^2.
-- alpha has live DF 1 and raw DF 3. Using raw DF would rank alpha below beta.
select id, round(match(body) against('alpha beta' in bm25 mode), 5) as score
from docs where match(body) against('alpha beta' in bm25 mode) order by score desc, id;

drop database ft2_live_df;
set ft2_relevancy_algorithm = @old_ft2_algo;
set experimental_fulltext2_index = @old_ft2_enabled;
