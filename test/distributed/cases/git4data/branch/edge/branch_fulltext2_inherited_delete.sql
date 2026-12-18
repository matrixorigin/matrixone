-- A DATA BRANCH copies an already-built fulltext2 index and then maintains the
-- copy from a CDC range that starts BEFORE the clone's own row appends, so those
-- appends share one range with the branch's first DML. A branch DELETE of a row
-- inherited from the copied base must therefore still shadow the copied posting:
-- the COVERED match path projects straight out of the index, so there is no
-- base-table join to mask a stale entry (#28847).
set @saved_fulltext2 = @@experimental_fulltext2_index;
set experimental_fulltext2_index = 1;

drop database if exists issue28847_branch_ft2_delete;
create database issue28847_branch_ft2_delete;
use issue28847_branch_ft2_delete;

create table src(
  id bigint primary key,
  body text not null,
  tag int not null,
  fulltext2 ft(body) include(tag)
);
insert into src values
  (1, 'alpha inherited row', 10),
  (2, 'beta retained row', 20);

-- A persisted source tail proves ISCP is ready to drain the seed job during
-- branch DDL. Build the source base only after the executor has processed CDC.
set @src_index = (
  select distinct index_table_name from mo_catalog.mo_indexes
  where name = 'ft' and algo_table_type = 'ftv2_index' and table_id = (
    select rel_id from mo_catalog.mo_tables
    where reldatabase = database() and relname = 'src'
  )
);
set @src_ready_sql = concat(
  'select count(*) > 0 as src_cdc_ready from `', @src_index,
  '` where tag = 1 and index_id = ''cdc_tail'''
);
prepare wait_src_ft2 from @src_ready_sql;
-- @wait_expect(2, 90)
execute wait_src_ft2;
deallocate prepare wait_src_ft2;
alter table src alter reindex ft fulltext2 force_sync;

-- Control: the source index is BUILT rather than copied and has always been
-- correct. It must stay correct after the branch deletes its own copy.
-- @separator:table
-- @regex("Table Function on fulltext2_search", true)
-- @regex("Join", false)
explain select id, tag from src
where match(body) against('alpha' in boolean mode) order by id;
select id, tag from src
where match(body) against('alpha' in boolean mode) order by id;

-- Hold ISCP job discovery until the clone and both DML commits are visible.
select enable_fault_injection();
select add_fault_point('fj/cdc/executor',':::','echo',0,'applyISCPLog');
data branch create table leaf from src;
set @before_leaf_dml = (select watermark from change_watermark() w);

-- Commit the phantom INSERT separately so storage records both operations.
-- Its trailing DELETE is for a key the copied index never held.
insert into leaf values (9, 'alpha phantom', 90);
begin;
delete from leaf where id = 1;
delete from leaf where id = 9;
insert into leaf values (3, 'alpha branch new', 30);
commit;
select remove_fault_point('fj/cdc/executor');
select disable_fault_injection();

-- Wait for the durable ISCP watermark to reach the transaction's actual commit
-- timestamp before the first branch search. Row 3 marks the transaction that
-- deleted rows 1 and 9. A later wall-clock bound could require a clean iteration
-- to publish progress even after the DML has been applied.
set @leaf_id = (
  select rel_id from mo_catalog.mo_tables
  where reldatabase = database() and relname = 'leaf'
);
set @after_leaf_dml = (select watermark from change_watermark() w);
set @leaf_commit = (
  select commit_ts from table_changes(
    'issue28847_branch_ft2_delete', 'leaf', @before_leaf_dml, @after_leaf_dml
  ) c where change_type = 'insert' and id = 3
);
-- @wait_expect(2, 90)
select coalesce(min(
  (cast(substring_index(watermark, '-', 1) as unsigned),
   cast(substring_index(watermark, '-', -1) as unsigned)) >=
  (cast(substring_index(@leaf_commit, '-', 1) as unsigned),
   cast(substring_index(@leaf_commit, '-', -1) as unsigned))
), 0) as ready from mo_catalog.mo_iscp_log
where table_id = @leaf_id and job_name = 'index_ft' and drop_at is null;

-- Base truth: only the retained inherited row and the new branch row survive.
-- @separator:table
select id, body, tag from leaf order by id;

-- COVERED path (id and tag both come from the index, so the plan has no join).
-- Before the fix this returned the deleted inherited row 1 alongside 3.
-- @separator:table
-- @regex("Table Function on fulltext2_search", true)
-- @regex("Join", false)
explain select id, tag from leaf
where match(body) against('alpha' in boolean mode) order by id;
select id, tag from leaf
where match(body) against('alpha' in boolean mode) order by id;
select id from leaf
where match(body) against('alpha' in boolean mode) order by id;

-- JOINED path: projecting a base-table column always filtered the ghost, which
-- is why the two equivalent predicates disagreed. They must agree now.
-- @separator:table
-- @regex("Join Type: INNER", true)
explain select id, body from leaf
where match(body) against('alpha' in boolean mode) order by id;
select id, body from leaf
where match(body) against('alpha' in boolean mode) order by id;

-- The retained inherited row keeps its copied INCLUDE value: the tombstone of a
-- sibling must not disturb it.
-- @separator:table
select id, tag from leaf
where match(body) against('beta' in boolean mode) order by id;

-- The row created and destroyed inside the branch window is gone from both the
-- base table and the index, and it did not take a real row with it.
-- @separator:table
select id, tag from leaf
where match(body) against('phantom' in boolean mode) order by id;

-- Branch DML never reaches back into the source index.
-- @separator:table
select id, tag from src
where match(body) against('alpha' in boolean mode) order by id;

drop database issue28847_branch_ft2_delete;
set experimental_fulltext2_index = @saved_fulltext2;
