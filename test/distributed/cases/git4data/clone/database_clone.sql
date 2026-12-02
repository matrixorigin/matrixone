drop database if exists db0;
create database db0;
use db0;

-- @metacmp(true)
select 'abc' regexp 'ABC', 'abc' not regexp 'ABC';
-- @metacmp(true)
select cast('10 ' as unsigned integer), cast('-10 ' as signed integer);
create table s1(a int);
insert into s1 select * from generate_series(1,5)g;

-- issue#27091: database clone must restore database-scoped stored procedures,
-- including arguments and the SQL mode used to parse their bodies on CALL.
create procedure db0.p_answer() 'begin select 42 as answer; end';
create procedure db0.p_double(in input_value int, out output_value int) 'begin set output_value = input_value * 2; end';
create procedure db0.p_source_qualified() 'begin select count(*) as answer from db0.s1; end';
create procedure db0.p_labeled_repeat() 'begin declare n int default 0; repeat_label: repeat set n = n + 1; select count(*) as answer from db0.s1; until n >= 1 end repeat repeat_label; end';
create procedure db0.p_labeled_loop() 'begin loop_label: loop select count(*) as answer from db0.s1; if true then leave loop_label; end if; iterate loop_label; end loop loop_label; end';
set sql_mode = 'PIPES_AS_CONCAT';
create procedure db0.p_sql_mode() 'begin select ''a'' || ''b'' as answer; end';
set sql_mode = default;

-- A Starlark procedure that executes a literal mo.sql query must bind the
-- clone just like the equivalent SQL procedure body.
create table db0.clone_probe(id int primary key, v varchar(32));
insert into db0.clone_probe values (1, 'source-v1');
create procedure db0.p_clone_probe_sql() 'begin select v as answer from db0.clone_probe where id = 1; end';
create procedure db0.p_clone_probe_starlark(out answer varchar) language 'starlark'
$$
attempt = 0
while attempt < 1: attempt += 1 # Starlark loop comment
rows, err = mo.sql("select v from db0.clone_probe where id = 1 and v regexp '[a-z]+-v[0-9]+' and v not regexp '^missing'")
out_answer = "ERR" if err != None or attempt != 1 else rows[0][0]
$$;
create procedure db0.p_clone_probe_starlark_lhs(out answer varchar) language 'starlark'
$$
values = {}
values[mo.sql("select v from db0.clone_probe where id = 1")[0][0][0]] = 1
out_answer = list(values)[0]
$$;
create procedure db0.p_clone_probe_starlark_for() language 'starlark'
$$
values = {}
for values[mo.sql("update db0.clone_probe set v = 'clone-for' where id = 1")[1]] in [1]: pass
$$;
create procedure db0.p_clone_probe_starlark_json(out answer varchar) language 'starlark'
$$
rows, err = mo.sql("select jt.`item-id` from db0.clone_probe t, json_table(json_array(t.v), '\x24[*]' columns (`item-id` varchar(32) path '\x24')) jt where t.id = 1")
out_answer = "ERR" if err != None else rows[0][0]
$$;
create procedure db0.p_clone_probe_starlark_shadowed(in `set` int, out answer int) language 'starlark'
$$
def add_one(mo): return mo + 1
out_answer = add_one(4) + dict(mo=42)["mo"] + set
$$;

set sql_mode = 'PIPES_AS_CONCAT';
create procedure db0.p_clone_probe_starlark_literal(out answer varchar) language 'starlark'
$$
rows, err = mo.sql("""select concat(v, ':"x"'), 1 || 0, cast(_binary X'3132' as unsigned), cast(4294967296 as unsigned integer), cast(-4294967296 as signed int) from db0.clone_probe where id = 1""")
out_answer = "ERR" if err != None else ":".join(rows[0])
$$;
set sql_mode = default;

-- Functions are catalog metadata too. They must be restored before a view that
-- binds them, and source-qualified routine queries must bind the clone.
create function db0.f_clone_answer() returns int language sql as 'select count(*) from db0.s1';
create view db0.v_clone_answer as select f_clone_answer() as answer;

create database db0_copy_0 clone db0;
update db0.clone_probe set v = 'source-v2' where id = 1;
update db0_copy_0.clone_probe set v = 'clone-v2' where id = 1;
show tables from db0_copy_0;
select * from db0_copy_0.s1;
select name from mo_catalog.mo_stored_procedure
where db = 'db0_copy_0'
order by name;
select name from mo_catalog.mo_user_defined_function
where db = 'db0_copy_0'
order by name;
call db0_copy_0.p_answer();
call db0_copy_0.p_double(21, @db0_copy_double);
select @db0_copy_double;
call db0_copy_0.p_sql_mode();
call db0_copy_0.p_clone_probe_sql();
call db0_copy_0.p_clone_probe_starlark(@db0_clone_starlark);
select @db0_clone_starlark;
select count(*) as preserved_loop_comment from mo_catalog.mo_stored_procedure where db = 'db0_copy_0' and name = 'p_clone_probe_starlark' and body like '%# Starlark loop comment%';
call db0_copy_0.p_clone_probe_starlark_lhs(@db0_clone_starlark_lhs);
select @db0_clone_starlark_lhs;
call db0_copy_0.p_clone_probe_starlark_json(@cloned_json);
select @cloned_json;
call db0_copy_0.p_clone_probe_starlark_shadowed(7, @shadowed_names);
select @shadowed_names;
call db0.p_clone_probe_starlark_literal(@src_literal);
select @src_literal;
call db0_copy_0.p_clone_probe_starlark_literal(@clone_literal);
select @clone_literal;
call db0_copy_0.p_clone_probe_starlark_for();
select v from db0.clone_probe where id = 1;
select v from db0_copy_0.clone_probe where id = 1;

create database db0_copy_1 clone db0 to account sys;
show tables from db0_copy_1;
select * from db0_copy_1.s1;
call db0_copy_1.p_answer();

drop database db0;
use db0_copy_0;
call p_source_qualified();
call p_labeled_repeat();
call p_labeled_loop();
select f_clone_answer();
select * from v_clone_answer;

-- A routine may execute ALTER through the normal-SQL path. Nested foreign-key
-- references must bind the clone after its source database has been removed.
drop database if exists db_alter_clone_source;
drop database if exists db_alter_clone_copy;
create database db_alter_clone_source;
create table db_alter_clone_source.parent (id int primary key);
create table db_alter_clone_source.child (parent_id int);
create procedure db_alter_clone_source.p_add_fk() 'begin alter table db_alter_clone_source.child add constraint fk_child_parent foreign key (parent_id) references db_alter_clone_source.parent(id); end';
create procedure db_alter_clone_source.`order`() 'begin insert into db_alter_clone_source.child values (null); end';
create procedure db_alter_clone_source.p_quoted_call() language 'starlark'
$$
rows, err = mo.sql("call db_alter_clone_source.`order`()")
$$;
create database db_alter_clone_copy clone db_alter_clone_source;
drop database db_alter_clone_source;
call db_alter_clone_copy.p_add_fk();
call db_alter_clone_copy.p_quoted_call();
select count(*) as quoted_call_rows from db_alter_clone_copy.child;
drop database db_alter_clone_copy;

-- Preserve the right-hand NATURAL JOIN group and the SELECT * column order.
create database db_join_clone_src;
create table db_join_clone_src.t1(c int, b int);
create table db_join_clone_src.t2(a int, b int);
create table db_join_clone_src.t3(b int, c int);
create table db_join_clone_src.replace_probe(id int primary key, v int default 7);
create table db_join_clone_src.`sales.ledger` (original_column int);
create table db_join_clone_src.ledger (other_column int);
insert into db_join_clone_src.t1 values (3, 1);
insert into db_join_clone_src.t2 values (2, 1);
insert into db_join_clone_src.t3 values (1, 3);
-- @metacmp(true)
select (select count(*) from db_join_clone_src.t1 a join (db_join_clone_src.t1 b join db_join_clone_src.t1 c));
create procedure db_join_clone_src.p(out answer varchar) language 'starlark'
$$
rows, err = mo.sql("select * from db_join_clone_src.t1 natural join (db_join_clone_src.t2 natural join db_join_clone_src.t3) order by c,b,a")
out_answer = "ERR" if err != None else rows[0][0]
$$;
create procedure db_join_clone_src.p_replace() language 'starlark'
$$
rows, err = mo.sql("replace into db_join_clone_src.replace_probe set id = 1, v = v + 1")
$$;
create procedure db_join_clone_src.p_sample(out answer int) language 'starlark'
$$
rows, err = mo.sql("select sample(b, 0.04 percent) from db_join_clone_src.t3")
out_answer = 1 if err == None else 0
$$;
create procedure db_join_clone_src.p_describe(out answer varchar) language 'starlark'
$$
rows, err = mo.sql("describe db_join_clone_src.t1 b")
out_answer = rows[0][0] if err == None and len(rows) == 1 else "ERR"
$$;
create procedure db_join_clone_src.p_export() language 'starlark' 'rows, err = mo.sql("select a, b from db_join_clone_src.t2 into outfile ''issue_29150_clone.csv'' fields terminated by ''|'' enclosed by '''' header ''false''")';
create procedure db_join_clone_src.p_multi_update(out answer varchar(128)) language 'starlark'
$$
rows, err = mo.sql("update db_join_clone_src.t1, db_join_clone_src.t2 set t1.b = 7 returning t1.b")
out_answer = "unexpected success" if err == None else err
$$;
create procedure db_join_clone_src.p_prepare() language 'starlark'
$$
rows, err = mo.sql("prepare clone_assignment from set @clone_prepared_hit = (select max(c) from db_join_clone_src.t1)")
$$;
create procedure db_join_clone_src.p_enum() language 'starlark'
$$
rows, err = mo.sql(r"create view db_join_clone_src.v_enum as select cast(1 as enum('north\\west','east')) as ev from db_join_clone_src.t1")
$$;
create procedure db_join_clone_src.p_show_columns(out answer varchar(128)) language 'starlark'
$$
rows, err = mo.sql("show columns from `sales.ledger` from db_join_clone_src")
out_answer = rows[0][0] if err == None else err
$$;
create procedure db_join_clone_src.p_derived_heading(out answer varchar(128)) language 'starlark'
$$
rows, err = mo.sql("select q.`max(db_join_clone_src.t1.c)` from (select max(db_join_clone_src.t1.c) from db_join_clone_src.t1) q")
out_answer = rows[0][0] if err == None else err
$$;
create procedure db_join_clone_src.p_single_sample_heading(out answer varchar(128)) language 'starlark'
$$
rows, err = mo.sql("select q.`db_join_clone_src.t1.c + 1` from (select sample(db_join_clone_src.t1.c + 1, 100 percent) from db_join_clone_src.t1) q")
out_answer = rows[0][0] if err == None else err
$$;
create table db_join_clone_src.show_filter_src(id int);
create procedure db_join_clone_src.p_show_filter(out answer varchar(256)) language 'starlark'
$$
explicit, err1 = mo.sql("show tables from db_join_clone_src where Tables_in_db_join_clone_src like 'show_filter_%'")
implicit, err2 = mo.sql("show full tables where tbl.`Tables_in_db_join_clone_src` like 'show_filter_%'")
out_answer = explicit[0][0] + ":" + implicit[0][0] if err1 == None and err2 == None else str(err1) + ":" + str(err2)
$$;
create table db_join_clone_src.interval_probe(abc varchar(32));
insert into db_join_clone_src.interval_probe values ('long-bound');
create procedure db_join_clone_src.p_interval(out answer int) language 'starlark'
$$
rows, err = mo.sql("select interval(5, length('abc'), 20) from db_join_clone_src.interval_probe")
out_answer = -1 if err != None else int(rows[0][0])
$$;
create table db_join_clone_src.literal_probe(id int);
insert into db_join_clone_src.literal_probe values (1);
create procedure db_join_clone_src.p_float_scale(out answer int) language 'starlark'
$$
rows, err = mo.sql("select cast(cast(id+16777216 as float(25,0)) as signed) from db_join_clone_src.literal_probe")
out_answer = -1 if err != None else int(rows[0][0])
$$;
create procedure db_join_clone_src.p_encoded_literal(out answer varchar(128)) language 'starlark'
$$
rows, err = mo.sql("select hex(_utf8mb4 X'ff5c'), hex(_binary _utf8mb4 X'ff5c') from db_join_clone_src.literal_probe")
out_answer = ":".join(rows[0]) if err == None else err
$$;
create table db_join_clone_src.empty_literal_probe(v varbinary(8), `0x` varbinary(8), `0b` varbinary(8));
insert into db_join_clone_src.empty_literal_probe values (X'', X'01', X'01'), (X'01', X'01', X'01'), (X'02', X'02', X'02');
create procedure db_join_clone_src.p_empty_literals(out answer varchar(128)) language 'starlark'
$$
hex_count, err1 = mo.sql("select count(*) from db_join_clone_src.empty_literal_probe where v = X''")
bit_count, err2 = mo.sql("select count(*) from db_join_clone_src.empty_literal_probe where v = B''")
out_answer = hex_count[0][0] + ":" + bit_count[0][0] if err1 == None and err2 == None else str(err1) + ":" + str(err2)
$$;
create procedure db_join_clone_src.p_sequence_boundary() language 'starlark'
$$
rows, err = mo.sql("create sequence db_join_clone_src.boundary_seq as bigint minvalue -9223372036854775808 maxvalue 9223372036854775807 start with -9223372036854775808")
$$;
create procedure db_join_clone_src.p_geo_width(out answer varchar(128)) language 'starlark'
$$
rows, err = mo.sql("select length(cast(cast(st_geomfromtext('POINT(1 2)') as geometry32) as varbinary)), length(cast(cast(st_geomfromtext('POINT(1 2)') as point32) as varbinary)) from db_join_clone_src.literal_probe")
out_answer = ":".join(rows[0]) if err == None else err
$$;
create table db_join_clone_src.agg_probe(k int, v varchar(8));
insert into db_join_clone_src.agg_probe values (1,'a'), (2,'b'), (3,'c');
create procedure db_join_clone_src.p_listagg_order(out answer varchar(128)) language 'starlark'
$$
rows, err = mo.sql("select listagg(v, '-' order by k desc), listagg(v, '-') within group (order by k desc) from db_join_clone_src.agg_probe")
out_answer = ":".join(rows[0]) if err == None else err
$$;
create procedure db_join_clone_src.p_qualified_star_sql() 'begin select db_join_clone_src.t1.* from db_join_clone_src.t1; end';
create procedure db_join_clone_src.p_qualified_star_starlark(out answer int) language 'starlark'
$$
rows, err = mo.sql("select db_join_clone_src.t1.* from db_join_clone_src.t1")
out_answer = -1 if err != None else int(rows[0][0])
$$;
create table db_join_clone_src.collate_saved as select (select 'ordinary') collate utf8mb4_bin from db_join_clone_src.t1;
insert into db_join_clone_src.collate_saved values ('other');
create procedure db_join_clone_src.p_collate_heading(out answer int) language 'starlark'
$$
rows, err = mo.sql("select count(*) from (select (select 'ordinary') collate utf8mb4_bin from db_join_clone_src.t1) x natural join db_join_clone_src.collate_saved")
out_answer = -1 if err != None else int(rows[0][0])
$$;
create procedure db_join_clone_src.p_hex_heading() language 'starlark'
$$
rows, err = mo.sql("prepare clone_hex_heading from select BIT_COUNT(X'FF') from db_join_clone_src.literal_probe")
$$;
create table db_join_clone_src.convert_probe(n int);
insert into db_join_clone_src.convert_probe values (0);
create procedure db_join_clone_src.p_time_convert(out answer int) language 'starlark'
$$
rows, err = mo.sql("update db_join_clone_src.convert_probe set n = n + 1 where convert('04:05:06.123456', time(0)) is null")
out_answer = 1 if err == None else 0
$$;
create table db_join_clone_src.index_probe(n int);
create procedure db_join_clone_src.p_create_index(out answer int) language 'starlark'
$$
rows, err = mo.sql("create index `ix using btree` on db_join_clone_src.index_probe(n)")
out_answer = 1 if err == None else 0
$$;
create procedure db_join_clone_src.p_drop_index(out answer int) language 'starlark'
$$
rows, err = mo.sql("drop index `ix using btree` on db_join_clone_src.index_probe")
out_answer = 1 if err == None else 0
$$;
create database db_join_clone_dst clone db_join_clone_src;
call db_join_clone_src.p(@join_source);
call db_join_clone_dst.p(@join_target);
select concat(@join_source, ':', @join_target) as grouped_first_column;
call db_join_clone_dst.p_replace();
select concat(id, ':', v) as replaced_value from db_join_clone_dst.replace_probe;
select count(*) as source_replace_rows from db_join_clone_src.replace_probe;
select count(*) as preserved_sample_rate from mo_catalog.mo_stored_procedure where db = 'db_join_clone_dst' and name = 'p_sample' and body like '%0.04 percent%';
call db_join_clone_dst.p_sample(@sample_succeeded);
select @sample_succeeded;
call db_join_clone_src.p_describe(@describe_source);
call db_join_clone_dst.p_describe(@describe_target);
select concat(@describe_source, ':', @describe_target) as described_columns;
call db_join_clone_src.p_multi_update(@update_source);
call db_join_clone_dst.p_multi_update(@update_target);
select @update_source, @update_target;
select count(*) as preserved_export from mo_catalog.mo_stored_procedure where db = 'db_join_clone_dst' and name = 'p_export' and body like '%from `db_join_clone_dst`.`t2` into outfile ''issue_29150_clone.csv'' fields terminated by ''|'' enclosed by ''''%' and body like '%header ''false''%';
call db_join_clone_src.p_enum();
call db_join_clone_dst.p_enum();
select table_schema, hex(column_type) as enum_definition from information_schema.columns where table_schema in ('db_join_clone_src', 'db_join_clone_dst') and table_name = 'v_enum' order by table_schema;
update db_join_clone_dst.t1 set c = 9;
set @clone_prepared_hit = 99;
call db_join_clone_src.p_prepare();
execute clone_assignment;
select @clone_prepared_hit as source_prepared;
set @clone_prepared_hit = 88;
call db_join_clone_dst.p_prepare();
execute clone_assignment;
select @clone_prepared_hit as clone_prepared;
deallocate prepare clone_assignment;
call db_join_clone_src.p_show_columns(@show_source);
call db_join_clone_dst.p_show_columns(@show_target);
select @show_source, @show_target;
call db_join_clone_src.p_derived_heading(@derived_source);
call db_join_clone_dst.p_derived_heading(@derived_target);
select @derived_source, @derived_target;
call db_join_clone_src.p_single_sample_heading(@sample_source);
call db_join_clone_dst.p_single_sample_heading(@sample_target);
select @sample_source, @sample_target;
drop table db_join_clone_dst.show_filter_src;
create table db_join_clone_dst.show_filter_dst(id int);
call db_join_clone_src.p_show_filter(@show_filter_source);
call db_join_clone_dst.p_show_filter(@show_filter_target);
select @show_filter_source, @show_filter_target;
call db_join_clone_src.p_interval(@interval_source);
call db_join_clone_dst.p_interval(@interval_target);
select @interval_source, @interval_target;
call db_join_clone_src.p_float_scale(@float_source);
call db_join_clone_dst.p_float_scale(@float_target);
select @float_source, @float_target;
call db_join_clone_src.p_encoded_literal(@encoded_source);
call db_join_clone_dst.p_encoded_literal(@encoded_target);
select @encoded_source, @encoded_target;
call db_join_clone_src.p_empty_literals(@empty_source);
call db_join_clone_dst.p_empty_literals(@empty_target);
select @empty_source, @empty_target;
call db_join_clone_src.p_sequence_boundary();
call db_join_clone_dst.p_sequence_boundary();
use db_join_clone_src;
select nextval('boundary_seq') as source_sequence_start;
use db_join_clone_dst;
select nextval('boundary_seq') as clone_sequence_start;
use db0_copy_0;
call db_join_clone_src.p_geo_width(@geo_source);
call db_join_clone_dst.p_geo_width(@geo_target);
select @geo_source, @geo_target;
call db_join_clone_src.p_listagg_order(@listagg_source);
call db_join_clone_dst.p_listagg_order(@listagg_target);
select @listagg_source, @listagg_target;
select count(*) as preserved_inline_sort from mo_catalog.mo_stored_procedure where db = 'db_join_clone_dst' and name = 'p_listagg_order' and body like '%, ''-'' order by `k` desc)%';
select count(*) as remapped_qualified_stars from mo_catalog.mo_stored_procedure where db = 'db_join_clone_dst' and name in ('p_qualified_star_sql', 'p_qualified_star_starlark') and body like '%select `db_join_clone_dst`.`t1`.* from `db_join_clone_dst`.`t1`%';
call db_join_clone_src.p_qualified_star_sql();
call db_join_clone_dst.p_qualified_star_sql();
call db_join_clone_src.p_qualified_star_starlark(@star_source);
call db_join_clone_dst.p_qualified_star_starlark(@star_target);
select @star_source, @star_target;
call db_join_clone_src.p_collate_heading(@collate_source);
call db_join_clone_dst.p_collate_heading(@collate_target);
select @collate_source, @collate_target;
call db_join_clone_src.p_hex_heading();
-- @metacmp(true)
execute clone_hex_heading;
deallocate prepare clone_hex_heading;
call db_join_clone_dst.p_hex_heading();
-- @metacmp(true)
execute clone_hex_heading;
deallocate prepare clone_hex_heading;
select count(*) as preserved_hex_spelling from mo_catalog.mo_stored_procedure where db = 'db_join_clone_dst' and name = 'p_hex_heading' and locate(cast('BIT_COUNT(X''FF'')' as binary), cast(body as binary)) > 0;
call db_join_clone_src.p_time_convert(@convert_source);
call db_join_clone_dst.p_time_convert(@convert_target);
select @convert_source, @convert_target;
select n as source_updates from db_join_clone_src.convert_probe;
select n as clone_updates from db_join_clone_dst.convert_probe;
call db_join_clone_src.p_create_index(@index_source);
call db_join_clone_dst.p_create_index(@index_target);
select @index_source, @index_target;
select table_schema, index_name from information_schema.statistics where table_schema in ('db_join_clone_src', 'db_join_clone_dst') and table_name = 'index_probe' order by table_schema, index_name;
call db_join_clone_dst.p_drop_index(@index_dropped);
select @index_dropped;
select table_schema, index_name from information_schema.statistics where table_schema in ('db_join_clone_src', 'db_join_clone_dst') and table_name = 'index_probe' order by table_schema, index_name;
drop database db_join_clone_dst;
drop database db_join_clone_src;

create database `clone_销售`;
create table `clone_销售`.probe(n int);
insert into `clone_销售`.probe values (7);
create procedure `clone_销售`.p_constant(out answer int) language 'starlark'
$$
rows, err = mo.sql("select 42")
out_answer = -1 if err != None else int(rows[0][0])
$$;
create procedure `clone_销售`.p_read(out answer int) language 'starlark'
$$
rows, err = mo.sql("select n from `clone_销售`.probe")
out_answer = -1 if err != None else int(rows[0][0])
$$;
create procedure `clone_销售`.p_sql_read() 'begin select n as value_seen from `clone_销售`.probe; end';
create database `clone-销售副本` clone `clone_销售`;
update `clone-销售副本`.probe set n = 9;
call `clone-销售副本`.p_constant(@unicode_clone_constant);
select @unicode_clone_constant;
call `clone_销售`.p_read(@unicode_source);
call `clone-销售副本`.p_read(@unicode_clone);
select @unicode_source, @unicode_clone;
call `clone_销售`.p_sql_read();
call `clone-销售副本`.p_sql_read();
drop database `clone-销售副本`;
drop database `clone_销售`;

-- Rejected SQL must roll back the cloned database and all copied metadata.
create database db_clone_unaudited;
create table db_clone_unaudited.probe(id int);
create procedure db_clone_unaudited.p() language 'starlark'
$$
rows, err = mo.sql("execute prepared_probe")
$$;
create database db_clone_unaudited_copy clone db_clone_unaudited;
select count(*) as target_databases from mo_catalog.mo_database where datname = 'db_clone_unaudited_copy';
select count(*) as target_tables from mo_catalog.mo_tables where reldatabase = 'db_clone_unaudited_copy';
select count(*) as target_procedures from mo_catalog.mo_stored_procedure where db = 'db_clone_unaudited_copy';
drop procedure db_clone_unaudited.p;
create procedure db_clone_unaudited.p() language 'starlark'
$$
rows, err = mo.sql("select * from metadata_scan('fixture.probe', '*')")
$$;
create database db_clone_unaudited_copy clone db_clone_unaudited;
select count(*) as target_databases from mo_catalog.mo_database where datname = 'db_clone_unaudited_copy';
drop procedure db_clone_unaudited.p;
create procedure db_clone_unaudited.p() language 'starlark'
$$
rows, err = mo.sql("load data inline format='csv', data='7' into table db_clone_unaudited.probe fields terminated by ','")
$$;
create database db_clone_unaudited_copy clone db_clone_unaudited;
select count(*) as target_databases from mo_catalog.mo_database where datname = 'db_clone_unaudited_copy';
drop procedure db_clone_unaudited.p;
create procedure db_clone_unaudited.p() language 'starlark'
$$
rows, err = mo.sql("create table db_clone_unaudited.made (extra int default 7, id int primary key) as select id from db_clone_unaudited.probe")
$$;
create database db_clone_unaudited_copy clone db_clone_unaudited;
select count(*) as target_databases from mo_catalog.mo_database where datname = 'db_clone_unaudited_copy';
drop procedure db_clone_unaudited.p;
create procedure db_clone_unaudited.p() language 'starlark'
$$
rows, err = mo.sql("create table db_clone_unaudited.clustered (a int, b int) cluster by(a, b)")
$$;
create database db_clone_unaudited_copy clone db_clone_unaudited;
select count(*) as target_databases from mo_catalog.mo_database where datname = 'db_clone_unaudited_copy';
drop procedure db_clone_unaudited.p;
create procedure db_clone_unaudited.p() language 'starlark'
$$
rows, err = mo.sql(r"create table db_clone_unaudited.commented (a int) comment 'left\\nright'")
$$;
create database db_clone_unaudited_copy clone db_clone_unaudited;
select count(*) as target_databases from mo_catalog.mo_database where datname = 'db_clone_unaudited_copy';
drop procedure db_clone_unaudited.p;
create procedure db_clone_unaudited.p() language 'starlark'
$$
rows, err = mo.sql("alter table db_clone_unaudited.probe add column extra int default 7")
$$;
create database db_clone_unaudited_copy clone db_clone_unaudited;
select count(*) as target_databases from mo_catalog.mo_database where datname = 'db_clone_unaudited_copy';
drop procedure db_clone_unaudited.p;
create procedure db_clone_unaudited.p() language 'starlark'
$$
rows, err = mo.sql("prepare clone_ctas from create table made (extra int default 7, id int primary key) as select id from db_clone_unaudited.probe")
$$;
create database db_clone_unaudited_copy clone db_clone_unaudited;
select count(*) as target_databases from mo_catalog.mo_database where datname = 'db_clone_unaudited_copy';
drop procedure db_clone_unaudited.p;
create table db_clone_unaudited.sort_probe (id int, `abs(db_clone_unaudited.sort_probe.id)` int);
insert into db_clone_unaudited.sort_probe values (1,0),(2,-1);
create procedure db_clone_unaudited.p(out answer varchar(128)) language 'starlark'
$$
rows, err = mo.sql("select abs(db_clone_unaudited.sort_probe.id) from db_clone_unaudited.sort_probe order by `abs(db_clone_unaudited.sort_probe.id)` limit 1")
out_answer = rows[0][0] if err == None else err
$$;
call db_clone_unaudited.p(@original_sort_result);
select @original_sort_result;
create database db_clone_unaudited_copy clone db_clone_unaudited;
select count(*) as target_databases from mo_catalog.mo_database where datname = 'db_clone_unaudited_copy';
select count(*) as target_tables from mo_catalog.mo_tables where reldatabase = 'db_clone_unaudited_copy';
select count(*) as target_procedures from mo_catalog.mo_stored_procedure where db = 'db_clone_unaudited_copy';
drop procedure db_clone_unaudited.p;
create table db_clone_unaudited.sample_probe(id int, v int);
insert into db_clone_unaudited.sample_probe values (3, 15);
create procedure db_clone_unaudited.p(out answer varchar(128)) language 'starlark'
$$
rows, err = mo.sql("select q.`db_clone_unaudited.sample_probe.id + 1`, q.`db_clone_unaudited.sample_probe.v + 2` from (select sample(db_clone_unaudited.sample_probe.id + 1, db_clone_unaudited.sample_probe.v + 2, 100 percent) from db_clone_unaudited.sample_probe) q")
out_answer = ":".join(rows[0]) if err == None else err
$$;
call db_clone_unaudited.p(@original_sample_result);
select @original_sample_result;
create database db_clone_unaudited_copy clone db_clone_unaudited;
select count(*) as target_databases from mo_catalog.mo_database where datname = 'db_clone_unaudited_copy';
select count(*) as target_tables from mo_catalog.mo_tables where reldatabase = 'db_clone_unaudited_copy';
select count(*) as target_procedures from mo_catalog.mo_stored_procedure where db = 'db_clone_unaudited_copy';
drop database db_clone_unaudited;

-- View dependency sorting runs before the restore loop. Its UDF lookup must
-- therefore use the source snapshot, even after the live source is gone.
drop database if exists db_snapshot_udf;
drop database if exists db_snapshot_udf_copy;
drop snapshot if exists sp_snapshot_udf;
create database db_snapshot_udf;
use db_snapshot_udf;
create table db_snapshot_udf.t(a int);
insert into db_snapshot_udf.t values (7);
create function db_snapshot_udf.f_snapshot_answer() returns int language sql as 'select count(*) from db_snapshot_udf.t';
create view db_snapshot_udf.v_snapshot_answer as select f_snapshot_answer() as answer;
create snapshot sp_snapshot_udf for database db_snapshot_udf;
drop database db_snapshot_udf;
create database db_snapshot_udf_copy clone db_snapshot_udf {snapshot = "sp_snapshot_udf"};
use db_snapshot_udf_copy;
select f_snapshot_answer();
select * from v_snapshot_answer;
drop snapshot sp_snapshot_udf;
drop database db_snapshot_udf_copy;

drop database if exists db1;
create database db1;
use db1;

drop account if exists acc1;
drop account if exists acc2;

create account acc1 admin_name "root1" identified by "111";
create account acc2 admin_name "root2" identified by "111";

create table t1(a int, b int);
create table t2(a int, b int, primary key (a));
create table t3(a int, b int, primary key (a), index(a));
create procedure db1.p_cross_account() 'begin select 42 as answer; end';
create function db1.f_cross_account() returns int language sql as '42';

insert into t1 select *,* from generate_series(1,5)g;
insert into t2 select *,* from generate_series(1,5)g;
insert into t3 select *,* from generate_series(1,5)g;

-- across account clone need a snapshot.
create database db1_copy clone db1 to account acc1;
create snapshot sp_temp for database db1;
create database db1_copy clone db1 {snapshot = "sp_temp"} to account acc1;
drop snapshot sp_temp;

-- @session:id=2&user=acc1:root1&password=111
show tables from db1_copy;
select * from db1_copy.t1;
call db1_copy.p_cross_account();
use db1_copy;
select f_cross_account();
-- @session

drop snapshot if exists sp0;
create snapshot sp0 for account acc1;

create database db1_copy_copy clone db1_copy {snapshot = "sp0"} to account acc2;
-- @session:id=3&user=acc2:root2&password=111
show tables from db1_copy_copy;
select * from db1_copy_copy.t1;
call db1_copy_copy.p_cross_account();
use db1_copy_copy;
select f_cross_account();
-- @session

drop database if exists db2;
create database db2;
use db2;

create table r1 (a int);
insert into r1 values(1),(2),(3),(4);

create publication sys_pub database db2 account acc2;


-- @session:id=4&user=acc1:root1&password=111
drop database if exists db3;
create database db3;
use db3;

create table r2 (a int);
insert into r2 values(1),(2),(3),(4);

create publication acc1_pub database db3 account acc2;
-- @session

-- @session:id=5&user=acc2:root2&password=111
create database sub_sys from sys publication sys_pub;
create database sub_acc1 from acc1 publication acc1_pub;
-- @ignore:3,4,5,6,7,8
show subscriptions;

create database db4 clone sub_sys;
select * from db4.r1 order by a asc;

create database db5 clone sub_acc1;
select * from db5.r2 order by a asc;
-- @session

drop snapshot if exists sp0;
drop snapshot if exists sp1;
drop account if exists acc1;
drop account if exists acc2;
drop database if exists db0;
drop database if exists db0_copy_0;
drop database if exists db0_copy_1;
drop database if exists db1;
drop publication if exists sys_pub;
drop database if exists db2;

-- Mode 2 preserves the identity of distinct databases with case-variant names.
set @clone_saved_case_mode = @@global.lower_case_table_names;
set global lower_case_table_names = 2;
-- @session:id=6&user=sys:dump&password=111
select @@lower_case_table_names as active_case_mode;
create database clone_case_src;
create table clone_case_src.t(n int);
insert into clone_case_src.t values (7);
create database CLONE_CASE_SRC;
create table CLONE_CASE_SRC.t(n int);
create table CLONE_CASE_SRC.other_only(n int);
insert into CLONE_CASE_SRC.t values (99);
create procedure clone_case_src.p_case_sql() 'begin use clone_case_src; select clone_case_src.t.n as case_value from t; end';
create procedure clone_case_src.p_case_starlark(out seen int) language 'starlark'
$$
unused, use_err = mo.sql("use clone_case_src")
rows, err = mo.sql("select n from t")
out_seen = -1 if use_err != None or err != None else int(rows[0][0])
$$;
create procedure clone_case_src.p_case_pair_sql() 'begin select concat((select clone_case_src.t.n from t), '':'', (select CLONE_CASE_SRC.t.n from CLONE_CASE_SRC.t)) as case_pair; end';
create procedure clone_case_src.p_case_pair(out seen varchar(20)) language 'starlark'
$$
local_rows, local_err = mo.sql("select CLONE_CASE_SRC.t.n from clone_case_src.t")
other_rows, other_err = mo.sql("select clone_case_src.t.n from CLONE_CASE_SRC.t")
out_seen = "error" if local_err != None or other_err != None else str(local_rows[0][0]) + ":" + str(other_rows[0][0])
$$;
create procedure clone_case_src.p_case_other_write(out ok int) language 'starlark'
$$
unused, err = mo.sql("update CLONE_CASE_SRC.t set n = n + 1 where clone_case_src.t.n = 99")
out_ok = 1 if err == None else 0
$$;
create procedure clone_case_src.p_explicit_show(out seen varchar(32)) language 'starlark'
$$
unused, use_err = mo.sql("use CLONE_CASE_SRC")
rows, err = mo.sql("show tables from CLONE_CASE_SRC where Tables_in_CLONE_CASE_SRC = 'other_only'")
local_rows, local_err = mo.sql("show tables from clone_case_src where Tables_in_clone_case_src = 't'")
out_seen = "error" if use_err != None or err != None or local_err != None or len(rows) != 1 or len(local_rows) != 1 else rows[0][0] + ":" + local_rows[0][0]
$$;
create database CloneCaseCopy clone clone_case_src;
update CloneCaseCopy.t set n = 9;
select count(*) as exact_use_targets from mo_catalog.mo_stored_procedure where db = 'CloneCaseCopy' and locate(cast('use `CloneCaseCopy`' as binary), cast(body as binary)) > 0;
call clone_case_src.p_case_sql();
call CloneCaseCopy.p_case_sql();
call clone_case_src.p_case_starlark(@case_source);
call CloneCaseCopy.p_case_starlark(@case_copy);
select @case_source, @case_copy;
call clone_case_src.p_case_pair_sql();
call CloneCaseCopy.p_case_pair_sql();
call clone_case_src.p_case_pair(@case_pair_source);
call CloneCaseCopy.p_case_pair(@case_pair_copy);
select @case_pair_source, @case_pair_copy;
call clone_case_src.p_explicit_show(@show_source);
call CloneCaseCopy.p_explicit_show(@show_copy);
select @show_source, @show_copy;
call CloneCaseCopy.p_case_other_write(@case_write_ok);
select @case_write_ok;
select (select n from clone_case_src.t) as source_n, (select n from CLONE_CASE_SRC.t) as other_n, (select n from CloneCaseCopy.t) as clone_n;
create procedure clone_case_src.p_implicit_show(out seen varchar(32)) language 'starlark'
$$
unused, use_err = mo.sql("use CLONE_CASE_SRC")
rows, err = mo.sql("show tables where Tables_in_CLONE_CASE_SRC = 'other_only'")
out_seen = "error" if use_err != None or err != None else rows[0][0]
$$;
call clone_case_src.p_implicit_show(@source_implicit_show);
select @source_implicit_show;
create database RejectedCaseCopy clone clone_case_src;
select (select count(*) from mo_catalog.mo_database where datname = 'RejectedCaseCopy') as db_count, (select count(*) from mo_catalog.mo_tables where reldatabase = 'RejectedCaseCopy') as table_count, (select count(*) from mo_catalog.mo_stored_procedure where db = 'RejectedCaseCopy') as procedure_count;
-- @session
set global lower_case_table_names = 0;
-- @session:id=7&user=sys:dump&password=111
drop database if exists CloneCaseCopy;
drop database if exists RejectedCaseCopy;
drop database if exists CLONE_CASE_SRC;
drop database if exists clone_case_src;
-- @session
set global lower_case_table_names = @clone_saved_case_mode;
