-- #27964: ALTER must maintain FULLTEXT2 INCLUDE metadata and keep CDC indexing.
-- Poll the durable CDC tail against a baseline captured before each mutation.
-- Search only after that index generation's final mutation has synced, so a
-- per-CN search cache cannot be populated with an intermediate snapshot.
set experimental_fulltext2_index = 1;
drop database if exists ft2_include_rename;
create database ft2_include_rename;
use ft2_include_rename;

create table renamed (id bigint primary key, body text, status int, prio int);
create fulltext2 index ft_ren on renamed (body) include (status, prio);
set @find_index_sql = 'set @index_table = (select index_table_name from mo_catalog.mo_indexes where name = ''ft_ren'' and algo = ''fulltext2'' and algo_table_type = ''ftv2_index'' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = ''renamed''))';
prepare find_index from @find_index_sql;
execute find_index;
set @tail_sql = concat('select coalesce(max(chunk_id), -1) from `', database(), '`.`', @index_table, '` where index_id = ''cdc_tail'' and tag = 1');
set @capture_sql = concat('set @tail_before = (', @tail_sql, ')');
set @wait_sql = concat('select (', @tail_sql, ') > ? as ready');
prepare capture_tail from @capture_sql;
prepare wait_tail from @wait_sql;

execute capture_tail;
insert into renamed values (1, 'alpha', 10, 100), (2, 'beta', 20, 200);
-- @wait_expect(1, 120)
execute wait_tail using @tail_before;
deallocate prepare capture_tail;
deallocate prepare wait_tail;
select id, status, prio from renamed where match(body) against('alpha');
select id, status, prio from renamed where match(body) against('beta');

-- Existing indexes remain usable with the experimental flag off. Each SQL
-- entry point for creating a new index must still enforce the flag.
set experimental_fulltext2_index = 0;
create table gated (id bigint primary key, body text);
create fulltext2 index ft_new on gated (body);
alter table gated add fulltext2 ft_new (body);
create table gated_inline (id bigint primary key, body text, fulltext2 ft_new (body));

-- RENAME rebuilds the index with the new INCLUDE name. Resolve the replacement
-- before checking that an INSERT and an UPDATE each advance its CDC tail.
set @old_index_table = @index_table;
alter table renamed rename column status to state;
show create table renamed;
execute find_index;
select @index_table <> @old_index_table as rebuilt;
set @tail_sql = concat('select coalesce(max(chunk_id), -1) from `', database(), '`.`', @index_table, '` where index_id = ''cdc_tail'' and tag = 1');
set @capture_sql = concat('set @tail_before = (', @tail_sql, ')');
set @wait_sql = concat('select (', @tail_sql, ') > ? as ready');
prepare capture_tail from @capture_sql;
prepare wait_tail from @wait_sql;

execute capture_tail;
insert into renamed values (3, 'alpha', 30, 300);
-- @wait_expect(1, 120)
execute wait_tail using @tail_before;
execute capture_tail;
update renamed set body = 'gamma', state = 25, prio = 250 where id = 2;
-- @wait_expect(1, 120)
execute wait_tail using @tail_before;
deallocate prepare capture_tail;
deallocate prepare wait_tail;
select id, state, prio from renamed where match(body) against('alpha') order by id;
select id, state, prio from renamed where match(body) against('gamma');
select id, state from renamed where match(body) against('beta');

-- Case-only RENAME keeps the same normalized INCLUDE column and physical index.
set @old_index_table = @index_table;
alter table renamed rename column state to State, algorithm=inplace;
execute find_index;
select @index_table = @old_index_table as preserved;

-- MODIFY widens the covered column. Verify an INSERT and an INCLUDE-only
-- UPDATE preserve values outside the old INT range, including the prefilter.
set @old_index_table = @index_table;
alter table renamed modify column state bigint;
show create table renamed;
execute find_index;
select @index_table <> @old_index_table as rebuilt;
set @tail_sql = concat('select coalesce(max(chunk_id), -1) from `', database(), '`.`', @index_table, '` where index_id = ''cdc_tail'' and tag = 1');
set @capture_sql = concat('set @tail_before = (', @tail_sql, ')');
set @wait_sql = concat('select (', @tail_sql, ') > ? as ready');
prepare capture_tail from @capture_sql;
prepare wait_tail from @wait_sql;

execute capture_tail;
insert into renamed values (4, 'delta', 4000000000, 400);
-- @wait_expect(1, 120)
execute wait_tail using @tail_before;
execute capture_tail;
update renamed set state = 3000000000 where id = 3;
-- @wait_expect(1, 120)
execute wait_tail using @tail_before;
deallocate prepare capture_tail;
deallocate prepare wait_tail;
select id, state, prio from renamed where match(body) against('alpha') order by id;
select id, state from renamed where match(body) against('alpha') and state > 2147483647;
select id, state, prio from renamed where match(body) against('delta');

-- DROP removes the dependent index. Verify the surviving rows, then recreate
-- the index with the remaining INCLUDE column to exercise CDC after the drop.
alter table renamed drop column prio;
show create table renamed;
execute find_index;
select @index_table is null as removed;
select id, state from renamed order by id;
set experimental_fulltext2_index = 1;
create fulltext2 index ft_ren on renamed (body) include (state);
execute find_index;
set @tail_sql = concat('select coalesce(max(chunk_id), -1) from `', database(), '`.`', @index_table, '` where index_id = ''cdc_tail'' and tag = 1');
set @capture_sql = concat('set @tail_before = (', @tail_sql, ')');
set @wait_sql = concat('select (', @tail_sql, ') > ? as ready');
prepare capture_tail from @capture_sql;
prepare wait_tail from @wait_sql;

execute capture_tail;
insert into renamed values (5, 'epsilon', 5000000000);
-- @wait_expect(1, 120)
execute wait_tail using @tail_before;
execute capture_tail;
update renamed set body = 'zeta', state = 4500000000 where id = 4;
-- @wait_expect(1, 120)
execute wait_tail using @tail_before;
deallocate prepare capture_tail;
deallocate prepare wait_tail;
select id, state from renamed where match(body) against('alpha') order by id;
select id, state from renamed where match(body) against('epsilon');
select id, state from renamed where match(body) against('zeta');
select id, state from renamed where match(body) against('delta');

-- Renaming a column outside INCLUDE preserves the physical index. The final
-- post-index writes are already synced before this ALTER and database cleanup.
set @old_index_table = @index_table;
alter table renamed rename column id to pk;
show create table renamed;
execute find_index;
select @index_table = @old_index_table as preserved;
deallocate prepare find_index;
drop database ft2_include_rename;
