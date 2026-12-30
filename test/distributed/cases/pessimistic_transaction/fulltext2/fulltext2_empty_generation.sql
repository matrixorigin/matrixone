-- Each one-row commit below writes one CDC frame. Check the persisted high
-- watermark as well as MATCH: a local cache eviction can hide generation reuse.
set experimental_fulltext2_index = 1;
drop database if exists ft2_empty_generation;
create database ft2_empty_generation;
use ft2_empty_generation;
create table docs (id bigint primary key, body text);
create fulltext2 index ft on docs(body);
set @store = (select index_table_name from mo_catalog.mo_indexes where name = 'ft' and algo_table_type = 'ftv2_index' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'docs') limit 1);
set @meta = (select index_table_name from mo_catalog.mo_indexes where name = 'ft' and algo_table_type = 'ftv2_meta' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'docs') limit 1);
set @tail_sql = concat('select coalesce(max(chunk_id), -1) as tail_id from `', @store, '` where index_id = ''cdc_tail'' and tag = 1');
prepare tail_id from @tail_sql;
set @marker_sql = concat('select count(*) as markers from `', @meta, '` m join `', @store, '` s on m.index_id = concat(''cdc_tail:'', s.chunk_id) and m.recency = s.chunk_id and m.filesize = length(s.data) where s.index_id = ''cdc_tail'' and s.tag = 1 and m.nrow = 0');
prepare marker from @marker_sql;
set @sweep = mo_ctl('cn', 'SetVectorIndexFreshnessInterval', '1s');
select @sweep not like '%failed=[%' as all_cn_updated;

insert into docs values (101, 'apple');
-- @wait_expect(1, 120)
execute tail_id;
select id from docs where match(body) against('apple' in boolean mode) order by id;
delete from docs where id = 101;
-- @wait_expect(1, 120)
execute tail_id;
alter table docs alter reindex ft fulltext2 merge force_sync;
execute tail_id;
execute marker;
select id from docs where match(body) against('apple' in boolean mode) order by id;
insert into docs values (202, 'apple');
-- @wait_expect(1, 120)
execute tail_id;
-- @wait_expect(1, 60)
select id from docs where match(body) against('apple' in boolean mode) order by id;

delete from docs where id = 202;
-- @wait_expect(1, 120)
execute tail_id;
alter table docs alter reindex ft fulltext2 force_sync;
execute tail_id;
execute marker;
select id from docs where match(body) against('apple' in boolean mode) order by id;
insert into docs values (303, 'apple');
-- @wait_expect(1, 120)
execute tail_id;
-- @wait_expect(1, 60)
select id from docs where match(body) against('apple' in boolean mode) order by id;

-- A nonempty rebuild carries the watermark on the new base, without a tail.
alter table docs alter reindex ft fulltext2 force_sync;
execute tail_id;
set @base_sql = concat('select max(recency) as base_recency from `', @meta, '` where index_id not like ''cdc_tail:%''');
prepare base_recency from @base_sql;
execute base_recency;
select id from docs where match(body) against('apple' in boolean mode) order by id;
deallocate prepare base_recency;
deallocate prepare marker;
deallocate prepare tail_id;
set @sweep = mo_ctl('cn', 'SetVectorIndexFreshnessInterval', '0');
select @sweep not like '%failed=[%' as all_cn_restored;
drop database if exists ft2_empty_generation;
