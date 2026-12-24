-- #32062. Wait for durable progress, including the live generation only.
drop database if exists ft_clone_update;
create database ft_clone_update;
use ft_clone_update;
create table src(id int primary key, body text, fulltext fx(body) async);
insert into src values (1,'alpha keyword'),(2,'beta keyword'),(3,'gamma topic');
set @fence = cast(unix_timestamp(now(6)) * 1000000000 as unsigned);
set @progress = 'select count(*) = 1 as ready from mo_catalog.mo_iscp_log j join mo_catalog.mo_tables t on t.rel_id = j.table_id where t.reldatabase = database() and j.drop_at is null and j.job_state = 3 and json_extract(j.job_status, ''$.ErrorCode'') = 0 and cast(substring_index(j.watermark, ''-'', 1) as unsigned) > ';
set @poll = concat(@progress, @fence, ' and t.relname = ''src''');
prepare wait_src from @poll;
-- @wait_expect(2, 90)
execute wait_src;
deallocate prepare wait_src;
select id from src where match(body) against('keyword' in boolean mode) order by id;

-- Write immediately, before the clone's first range.
create table leaf clone src;
begin;
update leaf set body='delta topic' where id=1;
insert into leaf values (4,'epsilon keyword');
commit;
set @fence = cast(unix_timestamp(now(6)) * 1000000000 as unsigned);
set @poll = concat(@progress, @fence, ' and t.relname = ''leaf''');
prepare wait_leaf from @poll;
-- @wait_expect(2, 90)
execute wait_leaf;
deallocate prepare wait_leaf;
select id,body from leaf where match(body) against('keyword' in boolean mode) order by id;
select id,body from leaf where match(body) against('delta' in boolean mode) order by id;
create table derived as select id,body from leaf where match(body) against('keyword' in boolean mode);
select * from derived order by id;
select id from src where match(body) against('keyword' in boolean mode) order by id;

-- Same INSERT/DELETE/INSERT history for inherited id 1 and newly born id 5.
-- Check the postings directly so a join cannot hide id 3's deletion or duplicates.
-- Flushed objects may be absent from the clone tail. Untouched id 2 must
-- still be indexed exactly once after the initial snapshot.
set @flush_result = (select mo_ctl('dn','flush','ft_clone_update.src'));
create table mixed clone src;
insert into mixed values (5,'fresh early');
begin;
delete from mixed where id in (1,3,5);
insert into mixed values (1,'delta topic'),(5,'final tokens');
commit;
set @fence = cast(unix_timestamp(now(6)) * 1000000000 as unsigned);
set @poll = concat(@progress, @fence, ' and t.relname = ''mixed''');
prepare wait_mixed from @poll;
-- @wait_expect(2, 90)
execute wait_mixed;
deallocate prepare wait_mixed;
set @hidden = (select i.index_table_name from mo_catalog.mo_indexes i join mo_catalog.mo_tables t on t.rel_id = i.table_id where t.reldatabase = database() and t.relname = 'mixed' and i.name = 'fx');
set @postings = concat('select doc_id,word from `', @hidden, '` order by doc_id,word');
prepare read_postings from @postings;
execute read_postings;
deallocate prepare read_postings;
drop database ft_clone_update;
