-- update enum column with single-column secondary index
drop table if exists enum_idx05;
create table enum_idx05 (id int primary key, status enum('new','paid','shipped'), key idx_status(status));
insert into enum_idx05 values (1,'new'),(2,'paid');
update enum_idx05 set status='paid' where id=1;
select id, status from enum_idx05 order by id;
select id from enum_idx05 where status='new';
select id from enum_idx05 where status='paid' order by id;
drop table enum_idx05;

-- update enum column with composite secondary index
drop table if exists enum_idx06;
create table enum_idx06 (id int primary key, status enum('new','paid','shipped'), note varchar(20), key idx_note_status(note, status));
insert into enum_idx06 values (1,'new','n1'),(2,'paid','n2');
update enum_idx06 set status='paid', note='updated' where id=1;
select id, status, note from enum_idx06 order by id;
drop table enum_idx06;

-- update enum column with single-column unique index
drop table if exists enum_idx07;
create table enum_idx07 (id int primary key, status enum('new','paid','shipped'), note varchar(20), unique key uk_status(status));
insert into enum_idx07 values (1,'new','n1'),(2,'paid','n2');
update enum_idx07 set status='shipped' where id=1;
select id, status, note from enum_idx07 order by id;
select id from enum_idx07 where status='new';
select id from enum_idx07 where status='shipped';
-- unique conflict is properly raised; key name differs across exec modes, match prefix only
-- @regex("Duplicate entry", true)
update enum_idx07 set status='paid' where id=1;
select id, status, note from enum_idx07 order by id;
drop table enum_idx07;

-- update enum column with composite unique index
drop table if exists enum_idx08;
create table enum_idx08 (id int primary key, status enum('new','paid','shipped'), note varchar(20), unique key uk_note_status(note, status));
insert into enum_idx08 values (1,'new','n1'),(2,'paid','n2');
update enum_idx08 set status='shipped', note='updated' where id=1;
select id, status, note from enum_idx08 order by id;
-- both queries use the (note, status) composite unique index (two leading equal conds);
-- they verify the old index key was deleted and the new one written, not just the main table
select id from enum_idx08 where note='updated' and status='shipped';
select id from enum_idx08 where note='n1' and status='new';
-- composite unique conflict is properly raised; key name differs across exec modes, match prefix only
-- @regex("Duplicate entry", true)
update enum_idx08 set status='paid', note='n2' where id=1;
select id, status, note from enum_idx08 order by id;
drop table enum_idx08;

-- update set column with single-column secondary index
drop table if exists set_idx01;
create table set_idx01 (id int primary key, opts set('a','b','c'), key idx_opts(opts));
insert into set_idx01 values (1,'a'),(2,'b');
update set_idx01 set opts='c' where id=1;
select id, opts from set_idx01 order by id;
select id from set_idx01 where opts='a';
select id from set_idx01 where opts='c' order by id;
drop table set_idx01;

-- update set column with composite secondary index
drop table if exists set_idx02;
create table set_idx02 (id int primary key, opts set('a','b','c'), note varchar(20), key idx_note_opts(note, opts));
insert into set_idx02 values (1,'a','n1'),(2,'b','n2');
update set_idx02 set opts='c', note='updated' where id=1;
select id, opts, note from set_idx02 order by id;
drop table set_idx02;

-- update set column with single-column unique index (SET not allowed in unique key, verify error)
-- create table set_idx03 (id int primary key, opts set('a','b','c'), unique key uk_opts(opts));

-- delete enum values from a regular secondary index
drop table if exists enum_delete_idx01;
create table enum_delete_idx01 (id int primary key, status enum('new','paid','shipped'), key idx_status(status));
insert into enum_delete_idx01 values (1,'new'),(2,'paid'),(3,null);
delete from enum_delete_idx01 where id=2;
select row_count();
select id, status from enum_delete_idx01 order by id;
delete from enum_delete_idx01 where id=2;
select row_count();
drop table enum_delete_idx01;

-- delete an enum primary-key row
drop table if exists enum_delete_pk01;
create table enum_delete_pk01 (status enum('new','paid','shipped') primary key, note varchar(20));
insert into enum_delete_pk01 values ('new','n1'),('paid','n2'),('shipped','n3');
delete from enum_delete_pk01 where status='paid';
select row_count();
select status, note from enum_delete_pk01 order by status;
drop table enum_delete_pk01;

-- delete an enum unique-key row and reuse the removed key
drop table if exists enum_delete_uk01;
create table enum_delete_uk01 (id int primary key, status enum('new','paid','shipped'), unique key uk_status(status));
insert into enum_delete_uk01 values (1,'new'),(2,'paid');
delete from enum_delete_uk01 where id=1;
select row_count();
insert into enum_delete_uk01 values (3,'new');
select id, status from enum_delete_uk01 order by id;
drop table enum_delete_uk01;

-- delete a SET bitmap from a regular secondary index
drop table if exists set_delete_idx01;
create table set_delete_idx01 (id int primary key, opts set('a','b','c'), key idx_opts(opts));
insert into set_delete_idx01 values (1,'a,c'),(2,'b'),(3,null);
delete from set_delete_idx01 where id=1;
select row_count();
select id, opts from set_delete_idx01 order by id;
delete from set_delete_idx01 where id=1;
select row_count();
drop table set_delete_idx01;

-- delete a composite secondary key containing an ENUM value
drop table if exists enum_delete_idx02;
create table enum_delete_idx02 (id int primary key, status enum('new','paid','shipped'), note varchar(20), key idx_note_status(note, status));
insert into enum_delete_idx02 values (1,'new','n1'),(2,'paid','n2');
delete from enum_delete_idx02 where id=1;
select row_count();
select id, status, note from enum_delete_idx02 order by id;
drop table enum_delete_idx02;

-- ordered DELETE must preserve a SET empty-member bitmap through the result projection
drop table if exists set_delete_order01;
create table set_delete_order01 (id int primary key, opts set('', 'a'), key idx_opts(opts));
insert into set_delete_order01 values (1,1),(2,2);
delete from set_delete_order01 where id=1 order by id limit 1;
select row_count();
select id, opts from set_delete_order01 order by id;
drop table set_delete_order01;

-- multi-target DELETE uses the legacy source path; verify ENUM index cleanup and key reuse
drop table if exists enum_delete_multi_uk01;
drop table if exists enum_delete_multi_src01;
create table enum_delete_multi_uk01 (id int primary key, status enum('new','paid','shipped'), unique key uk_status(status));
create table enum_delete_multi_src01 (id int primary key);
insert into enum_delete_multi_uk01 values (1,'new'),(2,'paid');
insert into enum_delete_multi_src01 values (1),(2);
delete t,s from enum_delete_multi_uk01 t join enum_delete_multi_src01 s on t.id = s.id where t.id = 1;
insert into enum_delete_multi_uk01 values (3,'new');
select id, status from enum_delete_multi_uk01 order by id;
select id from enum_delete_multi_src01 order by id;
drop table enum_delete_multi_uk01;
drop table enum_delete_multi_src01;

-- Bind row-dependent ENUM assignments in the table scope before conversion.
set @enum_update_saved_mode = @@sql_mode;
set sql_mode = 'STRICT_TRANS_TABLES';
drop table if exists enum_expr_update;
create table enum_expr_update(id int primary key, e enum('a','b','1','') collate utf8mb4_bin, f enum('b','a','1','') collate utf8mb4_bin, seen int, key ie(e));
insert into enum_expr_update values (1,1,2,0),(2,2,2,0),(3,3,3,0),(4,4,4,0);
update enum_expr_update set e=if(e=1,2,1) where id=1;
update enum_expr_update set e=if(id=2,f,e) where id=2;
update enum_expr_update set e=concat(e,'') where id=3;
update enum_expr_update set e=if(e=1,2,1), seen=e+0 where id=2;
prepare enum_expr_p from 'update enum_expr_update set e=if(?=1,?,?) where id=?';
set @a=1, @b=1, @c=2, @d=1;
execute enum_expr_p using @a,@b,@c,@d;
set @b='1', @d=4;
execute enum_expr_p using @a,@b,@c,@d;
deallocate prepare enum_expr_p;
select id,concat('[',e,']') as label,e+0,f+0,seen from enum_expr_update order by id;
-- @regex("Data truncated", true)
update enum_expr_update set e=concat(e,'bad') where id=1;
select concat('[',e,']') as label,e+0 from enum_expr_update where id=1;
update ignore enum_expr_update set e=concat(e,'bad') where id=1;
show warnings;
select concat('[',e,']') as label,e+0 from enum_expr_update where id=1;
drop table enum_expr_update;

-- SET uses the same row-scope binding, with its own bitmap conversion.
drop table if exists set_expr_update;
create table set_expr_update(id int primary key,s set('a','b'),f set('b','a'),seen int,key iset(s));
insert into set_expr_update values (1,1,2,0),(2,2,2,0);
update set_expr_update set s=if(s+0=1,2,1) where id=1;
update set_expr_update set s=if(id=2,f,s) where id=2;
update set_expr_update set s=if(s+0=1,2,1),seen=s+0 where id=2;
select id,s,s+0,f+0,seen from set_expr_update order by id;
prepare set_expr_p from 'update set_expr_update set s=if(?=1,?,?) where id=?';
set @a=1,@b=1,@c=2,@d=1;
execute set_expr_p using @a,@b,@c,@d;
deallocate prepare set_expr_p;
prepare set_expr_p from 'update set_expr_update set s=if(?=1,?,\'b\') where id=?';
set @b='a',@d=2;
execute set_expr_p using @a,@b,@d;
deallocate prepare set_expr_p;
select id,s,s+0,seen from set_expr_update order by id;
-- @regex("Data truncated", true)
update set_expr_update set s=concat(s,',bad') where id=1;
update ignore set_expr_update set s=concat(s,',bad') where id=1;
show warnings;
select id,s,s+0 from set_expr_update order by id;
drop table set_expr_update;
drop table if exists set_empty_expr;
create table set_empty_expr(id int primary key,s set('','a'));
insert into set_empty_expr values (1,1),(2,0),(3,2);
update set_empty_expr set s=if(id=1,s,s) where id=1;
select id,s+0 from set_empty_expr order by id;
drop table set_empty_expr;
set sql_mode = @enum_update_saved_mode;
