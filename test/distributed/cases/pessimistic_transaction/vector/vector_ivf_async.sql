-- create table error
SET probe_limit=10;

-- Create ivf1_async
-- create vector index: create->create index->insert
create table ivf1_async(a int primary key, b vecf32(128),c int,key c_k(c));
insert into ivf1_async values(9774 ,"[1, 0, 1, 6, 6, 17, 47, 39, 2, 0, 1, 25, 27, 10, 56, 130, 18, 5, 2, 6, 15, 2, 19, 130, 42, 28, 1, 1, 2, 1, 0, 5, 0, 2, 4, 4, 31, 34, 44, 35, 9, 3, 8, 11, 33, 12, 61, 130, 130, 17, 0, 1, 6, 2, 9, 130, 111, 36, 0, 0, 11, 9, 1, 12, 2, 100, 130, 28, 7, 2, 6, 7, 9, 27, 130, 83, 5, 0, 1, 18, 130, 130, 84, 9, 0, 0, 2, 24, 111, 24, 0, 1, 37, 24, 2, 10, 12, 62, 33, 3, 0, 0, 0, 1, 3, 16, 106, 28, 0, 0, 0, 0, 17, 46, 85, 10, 0, 0, 1, 4, 11, 4, 2, 2, 9, 14, 8, 8]",3),(9775,"[0, 1, 1, 3, 0, 3, 46, 20, 1, 4, 17, 9, 1, 17, 108, 15, 0, 3, 37, 17, 6, 15, 116, 16, 6, 1, 4, 7, 7, 7, 9, 6, 0, 8, 10, 4, 26, 129, 27, 9, 0, 0, 5, 2, 11, 129, 129, 12, 103, 4, 0, 0, 2, 31, 129, 129, 94, 4, 0, 0, 0, 3, 13, 42, 0, 15, 38, 2, 70, 129, 1, 0, 5, 10, 40, 12, 74, 129, 6, 1, 129, 39, 6, 1, 2, 22, 9, 33, 122, 13, 0, 0, 0, 0, 5, 23, 4, 11, 9, 12, 45, 38, 1, 0, 0, 4, 36, 38, 57, 32, 0, 0, 82, 22, 9, 5, 13, 11, 3, 94, 35, 3, 0, 0, 0, 1, 16, 97]",5),(9776,"[10, 3, 8, 5, 48, 26, 5, 16, 17, 0, 0, 2, 132, 53, 1, 16, 112, 6, 0, 0, 7, 2, 1, 48, 48, 15, 18, 31, 3, 0, 0, 9, 6, 10, 19, 27, 50, 46, 17, 9, 18, 1, 4, 48, 132, 23, 3, 5, 132, 9, 4, 3, 11, 0, 2, 46, 84, 12, 10, 10, 1, 0, 12, 76, 26, 22, 16, 26, 35, 15, 3, 16, 15, 1, 51, 132, 125, 8, 1, 2, 132, 51, 67, 91, 8, 0, 0, 30, 126, 39, 32, 38, 4, 0, 1, 12, 24, 2, 2, 2, 4, 7, 2, 19, 93, 19, 70, 92, 2, 3, 1, 21, 36, 58, 132, 94, 0, 0, 0, 0, 21, 25, 57, 48, 1, 0, 0, 1]",3);
insert into ivf1_async values(9777, " [16, 15, 0, 0, 5, 46, 5, 5, 4, 0, 0, 0, 28, 118, 12, 5, 75, 44, 5, 0, 6, 32, 6, 49, 41, 74, 9, 1, 0, 0, 0, 9, 1, 9, 16, 41, 71, 80, 3, 0, 0, 4, 3, 5, 51, 106, 11, 3, 112, 28, 13, 1, 4, 8, 3, 104, 118, 14, 1, 1, 0, 0, 0, 88, 3, 27, 46, 118, 108, 49, 2, 0, 1, 46, 118, 118, 27, 12, 0, 0, 33, 118, 118, 8, 0, 0, 0, 4, 118, 95, 40, 0, 0, 0, 1, 11, 27, 38, 12, 12, 18, 29, 3, 2, 13, 30, 94, 78, 30, 19, 9, 3, 31, 45, 70, 42, 15, 1, 3, 12, 14, 22, 16, 2, 3, 17, 24, 13]",4),(9778,"[41, 0, 0, 7, 1, 1, 20, 67, 9, 0, 0, 0, 0, 31, 120, 61, 25, 0, 0, 0, 0, 10, 120, 90, 32, 0, 0, 1, 13, 11, 22, 50, 4, 0, 2, 93, 40, 15, 37, 18, 12, 2, 2, 19, 8, 44, 120, 25, 120, 5, 0, 0, 0, 2, 48, 97, 102, 14, 3, 3, 11, 9, 34, 41, 0, 0, 4, 120, 56, 3, 4, 5, 6, 15, 37, 116, 28, 0, 0, 3, 120, 120, 24, 6, 2, 0, 1, 28, 53, 90, 51, 11, 11, 2, 12, 14, 8, 6, 4, 30, 9, 1, 4, 22, 25, 79, 120, 66, 5, 0, 0, 6, 42, 120, 91, 43, 15, 2, 4, 39, 12, 9, 9, 12, 15, 5, 24, 36]",4);
create index idx01 using ivfflat on ivf1_async(b) lists=5 op_type "vector_l2_ops" ASYNC;
show create table ivf1_async;
desc ivf1_async;

insert into ivf1_async values(9779, " [10, 15, 0, 0, 5, 46, 5, 5, 4, 0, 0, 0, 28, 118, 12, 5, 75, 44, 5, 0, 6, 32, 6, 49, 41, 74, 9, 1, 0, 0, 0, 9, 1, 9, 16, 41, 71, 80, 3, 0, 0, 4, 3, 5, 51, 106, 11, 3, 112, 28, 13, 1, 4, 8, 3, 104, 118, 14, 1, 1, 0, 0, 0, 88, 3, 27, 46, 118, 108, 49, 2, 0, 1, 46, 118, 118, 27, 12, 0, 0, 33, 118, 118, 8, 0, 0, 0, 4, 118, 95, 40, 0, 0, 0, 1, 11, 27, 38, 12, 12, 18, 29, 3, 2, 13, 30, 94, 78, 30, 19, 9, 3, 31, 45, 70, 42, 15, 1, 3, 12, 14, 22, 16, 2, 3, 17, 24, 13]",4);

-- End Create ivf1_async


-- Create ivf3

create table ivf3(a bigint primary key, b vecf32(128));

load data infile {'filepath'='$resources/vector/sift128_base_10k.csv.gz', 'compression'='gzip'} into table ivf3 fields terminated by ':' parallel 'true';

select count(*) from ivf3;

create index idx3 using ivfflat on ivf3(b) op_type "vector_l2_ops" LISTS=100 ASYNC;

-- Job state can be idle before its CDC watermark reaches this write. Wait on the
-- committed entries payload so the next load exercises incremental sync.
set @ivf3_entries = (
    select index_table_name from mo_catalog.mo_indexes
    where name = 'idx3' and algo = 'ivfflat' and algo_table_type = 'entries'
      and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'ivf3')
    limit 1
);
set @ivf3_metadata = (
    select index_table_name from mo_catalog.mo_indexes
    where name = 'idx3' and algo = 'ivfflat' and algo_table_type = 'metadata'
      and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'ivf3')
    limit 1
);
set @wait_ivf3_seed_sql = concat(
    'select count(*) as active_ivf3_entries from `', database(), '`.`', @ivf3_entries,
    '` where `__mo_index_centroid_fk_version` = ',
    '(select cast(`__mo_index_val` as bigint) from `', database(), '`.`', @ivf3_metadata,
    '` where `__mo_index_key` = ''version'')'
);
prepare wait_ivf3_seed from @wait_ivf3_seed_sql;
-- @wait_expect(5, 180)
execute wait_ivf3_seed;
deallocate prepare wait_ivf3_seed;

load data infile {'filepath'='$resources/vector/sift128_base_10k_2.csv.gz', 'compression'='gzip'} into table ivf3 fields terminated by ':' parallel 'true';

select count(*) from ivf3;

-- End create ivf3


-- Create ivf4
-- composite primary key
create table ivf4(a bigint, b int, c vecf32(3), primary key (a, b));

insert into ivf4 values (0, 1, "[1,2,3]"), (1, 2, "[2,2,3]"), (2, 3, "[1,3,3]"), (3, 4, "[1,2,4]"), (4, 5, "[1,2,5]"), (5,6, NULL);

-- empty data
create index idx01 using ivfflat on ivf4(c) op_type "vector_l2_ops" LISTS=1 ASYNC;


-- End create ivf4

-- end create table

-- Poll committed payload counts instead of scheduler state; the latter only
-- describes the current iteration and can report completed between writes.
set @ivf1_entries = (
    select index_table_name from mo_catalog.mo_indexes
    where name = 'idx01' and algo = 'ivfflat' and algo_table_type = 'entries'
      and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'ivf1_async')
    limit 1
);
set @ivf1_metadata = (
    select index_table_name from mo_catalog.mo_indexes
    where name = 'idx01' and algo = 'ivfflat' and algo_table_type = 'metadata'
      and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'ivf1_async')
    limit 1
);
set @ivf4_entries = (
    select index_table_name from mo_catalog.mo_indexes
    where name = 'idx01' and algo = 'ivfflat' and algo_table_type = 'entries'
      and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'ivf4')
    limit 1
);
set @ivf4_metadata = (
    select index_table_name from mo_catalog.mo_indexes
    where name = 'idx01' and algo = 'ivfflat' and algo_table_type = 'metadata'
      and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'ivf4')
    limit 1
);
set @wait_ivf_sync_sql = concat(
    'select ',
    '(select count(*) from `', database(), '`.`', @ivf1_entries,
    '` where `__mo_index_centroid_fk_version` = (select cast(`__mo_index_val` as bigint) from `',
    database(), '`.`', @ivf1_metadata, '` where `__mo_index_key` = ''version'')) as active_ivf1_entries, ',
    '(select count(*) from `', database(), '`.`', @ivf3_entries,
    '` where `__mo_index_centroid_fk_version` = (select cast(`__mo_index_val` as bigint) from `',
    database(), '`.`', @ivf3_metadata, '` where `__mo_index_key` = ''version'')) as active_ivf3_entries, ',
    '(select count(*) from `', database(), '`.`', @ivf4_entries,
    '` where `__mo_index_centroid_fk_version` = (select cast(`__mo_index_val` as bigint) from `',
    database(), '`.`', @ivf4_metadata, '` where `__mo_index_key` = ''version'')) as active_ivf4_entries'
);
prepare wait_ivf_sync from @wait_ivf_sync_sql;
-- @wait_expect(5, 180)
execute wait_ivf_sync;
deallocate prepare wait_ivf_sync;


-- start SELECT

-- select ivf1_async

select * from ivf1_async order by  L2_DISTANCE(b, "[16, 15, 0, 0, 5, 46, 5, 5, 4, 0, 0, 0, 28, 118, 12, 5, 75, 44, 5, 0, 6, 32, 6, 49, 41, 74, 9, 1, 0, 0, 0, 9, 1, 9, 16, 41, 71, 80, 3, 0, 0, 4, 3, 5, 51, 106, 11, 3, 112, 28, 13, 1, 4, 8, 3, 104, 118, 14, 1, 1, 0, 0, 0, 88, 3, 27, 46, 118, 108, 49, 2, 0, 1, 46, 118, 118, 27, 12, 0, 0, 33, 118, 118, 8, 0, 0, 0, 4, 118, 95, 40, 0, 0, 0, 1, 11, 27, 38, 12, 12, 18, 29, 3, 2, 13, 30, 94, 78, 30, 19, 9, 3, 31, 45, 70, 42, 15, 1, 3, 12, 14, 22, 16, 2, 3, 17, 24, 13]") ASC LIMIT 2;


-- 9779
select * from ivf1_async order by L2_DISTANCE(b, "[10, 15, 0, 0, 5, 46, 5, 5, 4, 0, 0, 0, 28, 118, 12, 5, 75, 44, 5, 0, 6, 32, 6, 49, 41, 74, 9, 1, 0, 0, 0, 9, 1, 9, 16, 41, 71, 80, 3, 0, 0, 4, 3, 5, 51, 106, 11, 3, 112, 28, 13, 1, 4, 8, 3, 104, 118, 14, 1, 1, 0, 0, 0, 88, 3, 27, 46, 118, 108, 49, 2, 0, 1, 46, 118, 118, 27, 12, 0, 0, 33, 118, 118, 8, 0, 0, 0, 4, 118, 95, 40, 0, 0, 0, 1, 11, 27, 38, 12, 12, 18, 29, 3, 2, 13, 30, 94, 78, 30, 19, 9, 3, 31, 45, 70, 42, 15, 1, 3, 12, 14, 22, 16, 2, 3, 17, 24, 13]") ASC LIMIT 2;

-- end ivf1_async


-- select ivf3

-- One retry covers all four deterministic probes of the same async index.
-- @wait_expect(5, 60)
select case_name, a, b from (select 'base-last' as case_name, a, b from (select * from ivf3 order by L2_DISTANCE(b, "[14, 2, 0, 0, 0, 2, 42, 55, 9, 1, 0, 0, 18, 100, 77, 32, 89, 1, 0, 0, 19, 85, 15, 68, 52, 4, 0, 0, 0, 0, 2, 28, 34, 13, 5, 12, 49, 40, 39, 37, 24, 2, 0, 0, 34, 83, 88, 28, 119, 20, 0, 0, 41, 39, 13, 62, 119, 16, 2, 0, 0, 0, 10, 42, 9, 46, 82, 79, 64, 19, 2, 5, 10, 35, 26, 53, 84, 32, 34, 9, 119, 119, 21, 3, 3, 11, 17, 14, 119, 25, 8, 5, 0, 0, 11, 22, 23, 17, 42, 49, 17, 12, 5, 5, 12, 78, 119, 90, 27, 0, 4, 2, 48, 92, 112, 85, 15, 0, 2, 7, 50, 36, 15, 11, 1, 0, 0, 7]") ASC LIMIT 1) q union all select 'base-first', a, b from (select * from ivf3 order by L2_DISTANCE(b, "[0, 16, 35, 5, 32, 31, 14, 10, 11, 78, 55, 10, 45, 83, 11, 6, 14, 57, 102, 75, 20, 8, 3, 5, 67, 17, 19, 26, 5, 0, 1, 22, 60, 26, 7, 1, 18, 22, 84, 53, 85, 119, 119, 4, 24, 18, 7, 7, 1, 81, 106, 102, 72, 30, 6, 0, 9, 1, 9, 119, 72, 1, 4, 33, 119, 29, 6, 1, 0, 1, 14, 52, 119, 30, 3, 0, 0, 55, 92, 111, 2, 5, 4, 9, 22, 89, 96, 14, 1, 0, 1, 82, 59, 16, 20, 5, 25, 14, 11, 4, 0, 0, 1, 26, 47, 23, 4, 0, 0, 4, 38, 83, 30, 14, 9, 4, 9, 17, 23, 41, 0, 0, 2, 8, 19, 25, 23, 1]") ASC LIMIT 1) q union all select 'delta-first', a, b from (select * from ivf3 order by L2_DISTANCE(b, "[59, 0, 0, 1, 1, 1, 5, 100, 41, 0, 0, 4, 57, 34, 31, 115, 4, 0, 0, 12, 30, 33, 43, 85, 21, 0, 0, 14, 25, 9, 10, 60, 99, 11, 0, 0, 0, 0, 10, 55, 68, 1, 0, 3, 115, 65, 42, 115, 32, 3, 0, 4, 13, 21, 104, 115, 81, 15, 15, 23, 9, 2, 21, 75, 43, 20, 1, 0, 10, 2, 2, 20, 52, 35, 32, 61, 79, 8, 7, 41, 50, 106, 96, 20, 8, 2, 11, 39, 115, 48, 53, 11, 3, 0, 2, 43, 35, 11, 0, 1, 13, 7, 0, 1, 115, 58, 54, 29, 1, 2, 0, 3, 32, 115, 99, 34, 1, 0, 0, 0, 35, 15, 52, 44, 9, 0, 0, 18]") ASC LIMIT 1) q union all select 'delta-last', a, b from (select * from ivf3 order by L2_DISTANCE(b, "[0, 0, 0, 0, 0, 101, 82, 4, 2, 0, 0, 0, 3, 133, 133, 8, 46, 1, 2, 13, 15, 29, 87, 50, 22, 1, 0, 16, 25, 6, 18, 49, 5, 2, 0, 2, 3, 59, 70, 19, 18, 2, 0, 11, 42, 37, 30, 13, 133, 13, 4, 53, 28, 3, 8, 42, 77, 6, 11, 103, 36, 0, 0, 32, 7, 15, 59, 27, 2, 0, 2, 5, 14, 5, 55, 52, 51, 3, 2, 5, 133, 21, 10, 38, 26, 1, 0, 64, 71, 3, 10, 118, 53, 5, 6, 28, 33, 26, 73, 15, 0, 0, 0, 22, 13, 15, 133, 133, 4, 0, 0, 15, 107, 62, 46, 91, 9, 1, 7, 16, 28, 4, 0, 27, 33, 4, 15, 25]") ASC LIMIT 1) q) readiness order by case_name;

-- end ivf3


-- select ivf4

select *, L2_DISTANCE(c, "[2,2,3]") from ivf4 order by L2_DISTANCE(c, "[2,2,3]") LIMIT 6;

alter table ivf4 alter reindex idx01 ivfflat force_sync;

-- end t4

-- start t5: a COPY ALTER while the ASYNC training is pending (#33280)
-- The InitSQL is held by the fault point, so the ALTER runs before training: the
-- replacement clones no centroid and its job is seeded with the REINDEX initializer
-- (vars without columns). The row written after initialization is read through the index.

select enable_fault_injection();
select add_fault_point('fj/cdc/executor', ':::', 'echo', 0, 'processInitSQLNewTxn');
create table ivf5(id int primary key, v vecf32(2));
insert into ivf5 values(1, "[1,2]");
create index idx05 using ivfflat on ivf5(v) lists=1 op_type "vector_l2_ops" ASYNC;
alter table ivf5 add column x int default 0;
set @ctbl = (select index_table_name from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where relname = 'ivf5' and reldatabase = 'vector_ivf_async') and name = 'idx05' and algo_table_type = 'centroids');
set @q = concat('select count(*) as centroids from `', @ctbl, '`');
prepare s from @q;
execute s;
deallocate prepare s;
select json_extract(from_base64(json_unquote(json_extract(job_spec, '$.InitSQL'))), '$.vars') as vars from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'vector_ivf_async' and json_unquote(json_extract(job_spec, '$.TableName')) = 'ivf5';
select disable_fault_injection();
-- @wait_expect(5, 60)
select concat_ws(' ', json_unquote(json_extract(job_spec, '$.TableName')), json_extract(job_status, '$.Stage')) as job from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'vector_ivf_async' and json_unquote(json_extract(job_spec, '$.TableName')) = 'ivf5';
insert into ivf5 values(2, "[3,4]", 2);
-- @regex("Vector Index Scan on idx05 ", true)
explain select id from ivf5 order by l2_distance(v, "[5,6]") limit 2 by rank with option 'mode=post';
-- @wait_expect(5, 60)
select id from ivf5 order by l2_distance(v, "[5,6]") limit 2 by rank with option 'mode=post';
select id from ivf5 order by l2_distance(v, "[5,6]") limit 2 by rank with option 'mode=force';

-- end t5

-- start t6: RENAME TABLE and RENAME COLUMN while the ASYNC training is pending (#33278)
-- The InitSQL is held while the rename runs; its vars carry the new names.

select enable_fault_injection();
select add_fault_point('fj/cdc/executor', ':::', 'echo', 0, 'processInitSQLNewTxn');
create table ivf6(id int primary key, v vecf32(2));
insert into ivf6 values(1, "[1,2]");
create index idx06 using ivfflat on ivf6(v) lists=1 op_type "vector_l2_ops" ASYNC;
rename table ivf6 to ivf6_new;
select json_extract(from_base64(json_unquote(json_extract(job_spec, '$.InitSQL'))), '$.vars') as vars from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'vector_ivf_async' and json_unquote(json_extract(job_spec, '$.TableName')) = 'ivf6_new';
select disable_fault_injection();
-- @wait_expect(5, 60)
select concat_ws(' ', json_unquote(json_extract(job_spec, '$.TableName')), json_extract(job_status, '$.Stage')) as job from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'vector_ivf_async' and json_unquote(json_extract(job_spec, '$.TableName')) = 'ivf6_new';
insert into ivf6_new values(2, "[2,3]");
-- @regex("Vector Index Scan on idx06 ", true)
explain select id from ivf6_new order by l2_distance(v, "[2,3]") limit 2 by rank with option 'mode=post';
-- @wait_expect(5, 60)
select id from ivf6_new order by l2_distance(v, "[2,3]") limit 2 by rank with option 'mode=post';
select id from ivf6_new order by l2_distance(v, "[2,3]") limit 2 by rank with option 'mode=force';

select enable_fault_injection();
select add_fault_point('fj/cdc/executor', ':::', 'echo', 0, 'processInitSQLNewTxn');
create table ivf7(id int primary key, v vecf32(2));
insert into ivf7 values(1, "[1,2]"), (2, "[3,4]");
create index idx07 using ivfflat on ivf7(v) lists=1 op_type "vector_l2_ops" ASYNC;
alter table ivf7 rename column v to v2;
select json_extract(from_base64(json_unquote(json_extract(job_spec, '$.InitSQL'))), '$.vars') as vars from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'vector_ivf_async' and json_unquote(json_extract(job_spec, '$.TableName')) = 'ivf7';
select disable_fault_injection();
-- @wait_expect(5, 60)
select concat_ws(' ', json_unquote(json_extract(job_spec, '$.TableName')), json_extract(job_status, '$.Stage')) as job from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'vector_ivf_async' and json_unquote(json_extract(job_spec, '$.TableName')) = 'ivf7';
insert into ivf7 values(3, "[5,6]");
-- @regex("Vector Index Scan on idx07 ", true)
explain select id from ivf7 order by l2_distance(v2, "[5,6]") limit 3 by rank with option 'mode=post';
-- @wait_expect(5, 60)
select id from ivf7 order by l2_distance(v2, "[5,6]") limit 3 by rank with option 'mode=post';
select id from ivf7 order by l2_distance(v2, "[5,6]") limit 3 by rank with option 'mode=force';

-- end t6

-- start t7: a clone renamed before its restore initializer runs, with a control clone (#33278)

create table ivf8(id int primary key, v vecf32(2));
insert into ivf8 values(1, "[1,2]"), (2, "[3,4]");
create index idx08 using ivfflat on ivf8(v) lists=1 op_type "vector_l2_ops" ASYNC;
-- @wait_expect(5, 60)
select concat_ws(' ', json_unquote(json_extract(job_spec, '$.TableName')), json_extract(job_status, '$.Stage')) as job from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'vector_ivf_async' and json_unquote(json_extract(job_spec, '$.TableName')) = 'ivf8';
select enable_fault_injection();
select add_fault_point('fj/cdc/executor', ':::', 'echo', 0, 'processInitSQLNewTxn');
create table ivf8_ctl clone ivf8;
create table ivf8_ren clone ivf8;
alter table ivf8_ren rename to ivf8_new;
select concat_ws(' ', json_unquote(json_extract(job_spec, '$.TableName')), json_extract(from_base64(json_unquote(json_extract(job_spec, '$.InitSQL'))), '$.vars')) as job from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'vector_ivf_async' and json_unquote(json_extract(job_spec, '$.TableName')) in ('ivf8_ctl', 'ivf8_new') order by job;
select disable_fault_injection();
-- @wait_expect(5, 60)
select concat_ws(' ', json_unquote(json_extract(job_spec, '$.TableName')), json_extract(job_status, '$.Stage')) as job from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'vector_ivf_async' and json_unquote(json_extract(job_spec, '$.TableName')) in ('ivf8_ctl', 'ivf8_new') order by job;
insert into ivf8_ctl values(3, "[5,6]");
insert into ivf8_new values(3, "[5,6]");
-- @regex("Vector Index Scan on idx08 ", true)
explain select id from ivf8_new order by l2_distance(v, "[5,6]") limit 3 by rank with option 'mode=post';
-- @wait_expect(5, 60)
select id from ivf8_new order by l2_distance(v, "[5,6]") limit 3 by rank with option 'mode=post';
select id from ivf8_new order by l2_distance(v, "[5,6]") limit 3 by rank with option 'mode=force';
-- @wait_expect(5, 60)
select id from ivf8_ctl order by l2_distance(v, "[5,6]") limit 3 by rank with option 'mode=post';

-- end t7

-- start t8: an async CREATE INDEX whose primary key, vector column and table are renamed
-- before its build runs keeps its build, now naming the renamed table and columns (#33278)

select enable_fault_injection();
select add_fault_point('fj/cdc/executor', ':::', 'echo', 0, 'processInitSQLNewTxn');
create table ivf9(id int primary key, v vecf32(2));
insert into ivf9 values(1, "[1,2]"), (2, "[3,4]");
create index idx09 using ivfflat on ivf9(v) lists=1 op_type "vector_l2_ops" ASYNC;
alter table ivf9 rename column id to pk2;
alter table ivf9 rename column v to v2;
alter table ivf9 rename to ivf9_new;
select json_extract(from_base64(json_unquote(json_extract(job_spec, '$.InitSQL'))), '$.vars') as vars from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'vector_ivf_async' and json_unquote(json_extract(job_spec, '$.TableName')) = 'ivf9_new';
select disable_fault_injection();
-- @wait_expect(5, 60)
select concat_ws(' ', json_unquote(json_extract(job_spec, '$.TableName')), json_extract(job_status, '$.Stage')) as job from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'vector_ivf_async' and json_unquote(json_extract(job_spec, '$.TableName')) = 'ivf9_new';
insert into ivf9_new values(3, "[5,6]");
-- @regex("Vector Index Scan on idx09 ", true)
explain select pk2 from ivf9_new order by l2_distance(v2, "[5,6]") limit 3 by rank with option 'mode=post';
-- @wait_expect(5, 60)
select pk2 from ivf9_new order by l2_distance(v2, "[5,6]") limit 3 by rank with option 'mode=post';
select pk2 from ivf9_new order by l2_distance(v2, "[5,6]") limit 3 by rank with option 'mode=force';

-- end t8

-- drop tables

drop table ivf1_async;
drop table ivf3;
drop table ivf4;
drop table ivf5;
drop table ivf6_new;
drop table ivf7;
drop table ivf8;
drop table ivf8_ctl;
drop table ivf8_new;
drop table ivf9_new;
