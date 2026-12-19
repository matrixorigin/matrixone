drop database if exists fk_issue_33575;
create database fk_issue_33575;
use fk_issue_33575;
set foreign_key_checks = 1;

-- Issue 33575: the original BINARY/VARBINARY reproduction.
create table p(id binary(4) primary key);
insert into p values(0x41424344);
create table c(
  id int primary key,pid varbinary(8),
  constraint fk foreign key(pid) references p(id)
);
insert into c values(1,0x41424344);
insert into c values(2,0x45464748);
select id,hex(pid),length(pid) from c order by id;
select count(*) as surviving_rows from c;

-- A good row in a statement with a later orphan must not be partially written.
insert into c values(3,0x41424344),(4,0x45464748);
select id,hex(pid),length(pid) from c order by id;

-- Child UPDATE, NULL, and parent RESTRICT enforcement use the admitted FK.
update c set pid=0x41424344 where id=1;
update c set pid=0x45464748 where id=1;
select id,hex(pid),length(pid) from c order by id;
insert into c values(5,null);
select id,hex(pid),length(pid) from c order by id;
delete from p where id=0x41424344;
update p set id=0x45464748 where id=0x41424344;
select hex(id),length(id) from p;
select id,hex(pid),length(pid) from c order by id;

-- Ordinary and optimized parent lookups return the same exact bytes.
select hex(id) from p where id=0x41424344;
select hex(id) from p force index(primary) where id=0x41424344;

-- BINARY NUL padding is significant: only all four stored bytes match.
create table p_nul(id binary(4) primary key);
insert into p_nul values(0x61);
create table c_nul(
  id int primary key,pid varbinary(8),
  constraint fk_nul foreign key(pid) references p_nul(id)
);
insert into c_nul values(1,0x61000000);
insert into c_nul values(2,0x61);
insert into c_nul values(3,0x6100000000);
select id,hex(pid),length(pid) from c_nul order by id;

-- Reverse direction and different widths: VARBINARY parent, BINARY child.
create table p_reverse(id varbinary(8) primary key);
insert into p_reverse values(0x41424344);
create table c_reverse(
  id int primary key,pid binary(4),
  constraint fk_reverse foreign key(pid) references p_reverse(id)
);
insert into c_reverse values(1,0x41424344);
insert into c_reverse values(2,0x45464748);
select id,hex(pid),length(pid) from c_reverse order by id;
create table c_reverse_padded(
  id int primary key,pid binary(8),
  constraint fk_reverse_padded foreign key(pid) references p_reverse(id)
);
insert into c_reverse_padded values(1,0x41424344);
select count(*) as reverse_padded_rows from c_reverse_padded;

-- Exact-type control.
create table p_exact(id binary(4) primary key);
insert into p_exact values(0x41424344);
create table c_exact(
  id int primary key,pid binary(4),
  constraint fk_exact foreign key(pid) references p_exact(id)
);
insert into c_exact values(1,0x41424344);
insert into c_exact values(2,0x45464748);
select id,hex(pid),length(pid) from c_exact order by id;

-- ALTER ADD follows the same endpoint admission and enforcement path.
create table p_alter(id binary(4) primary key);
insert into p_alter values(0x41424344);
create table c_alter(id int primary key,pid varbinary(8));
alter table c_alter add constraint fk_alter foreign key(pid) references p_alter(id);
insert into c_alter values(1,0x41424344);
insert into c_alter values(2,0x45464748);
select id,hex(pid),length(pid) from c_alter order by id;
create table p_alter_reverse(id varbinary(8) primary key);
insert into p_alter_reverse values(0x41424344);
create table c_alter_reverse(id int primary key,pid binary(4));
alter table c_alter_reverse add constraint fk_alter_reverse foreign key(pid) references p_alter_reverse(id);
insert into c_alter_reverse values(1,0x41424344);
insert into c_alter_reverse values(2,0x45464748);
select id,hex(pid),length(pid) from c_alter_reverse order by id;

-- Nonempty ALTER ADD preserves every NUL byte and rejects shorter orphans.
create table p_alter_nonempty(id binary(4) primary key);
insert into p_alter_nonempty values(0x61);
create table c_alter_nonempty(id int primary key,pid varbinary(8));
insert into c_alter_nonempty values(1,0x61000000);
alter table c_alter_nonempty add constraint fk_alter_nonempty foreign key(pid) references p_alter_nonempty(id);
select count(*) as nonempty_constraint from information_schema.table_constraints
where table_schema='fk_issue_33575' and table_name='c_alter_nonempty'
and constraint_name='fk_alter_nonempty' and constraint_type='FOREIGN KEY';
select id,hex(pid),length(pid) from c_alter_nonempty;
create table c_alter_nonempty_orphan(id int primary key,pid varbinary(8));
insert into c_alter_nonempty_orphan values(1,0x61);
alter table c_alter_nonempty_orphan add constraint fk_alter_nonempty_orphan foreign key(pid) references p_alter_nonempty(id);
select count(*) as orphan_constraint from information_schema.table_constraints
where table_schema='fk_issue_33575' and table_name='c_alter_nonempty_orphan'
and constraint_name='fk_alter_nonempty_orphan' and constraint_type='FOREIGN KEY';
select id,hex(pid),length(pid) from c_alter_nonempty_orphan;

-- Parent UPDATE SET NULL preserves binary NUL matching.
create table p_update_set_null(id binary(4) primary key);
create table c_update_set_null(
  id int primary key,pid varbinary(8),
  constraint fk_update_set_null foreign key(pid) references p_update_set_null(id) on update set null
);
insert into p_update_set_null values(0x41424344);
insert into c_update_set_null values(1,0x41424344);
update p_update_set_null set id=0x61 where id=0x41424344;
select hex(id),length(id) from p_update_set_null;
select id,hex(pid),length(pid),pid is null as is_null from c_update_set_null;

-- Mixed CASCADE fails before assignment, leaving both binary images unchanged.
create table p_update_cascade(id binary(4) primary key);
create table c_update_cascade(
  id int primary key,pid varbinary(8),
  constraint fk_update_cascade foreign key(pid) references p_update_cascade(id) on update cascade
);
insert into p_update_cascade values(0x41424344);
insert into c_update_cascade values(1,0x41424344);
update p_update_cascade set id=0x61 where id=0x41424344;
select hex(id),length(id) from p_update_cascade;
select id,hex(pid),length(pid) from c_update_cascade;

-- DELETE CASCADE and SET NULL match all four padded bytes.
create table p_delete_cascade(id binary(4) primary key);
create table c_delete_cascade(
  id int primary key,pid varbinary(8),
  constraint fk_delete_cascade foreign key(pid) references p_delete_cascade(id) on delete cascade
);
insert into p_delete_cascade values(0x61);
insert into c_delete_cascade values(1,0x61000000);
delete from p_delete_cascade where id=0x61000000;
select count(*) as parent_count from p_delete_cascade;
select count(*) as child_count from c_delete_cascade;
create table p_delete_set_null(id binary(4) primary key);
create table c_delete_set_null(
  id int primary key,pid varbinary(8),
  constraint fk_delete_set_null foreign key(pid) references p_delete_set_null(id) on delete set null
);
insert into p_delete_set_null values(0x61);
insert into c_delete_set_null values(1,0x61000000);
delete from p_delete_set_null where id=0x61000000;
select count(*) as parent_count from p_delete_set_null;
select id,hex(pid),length(pid),pid is null as is_null from c_delete_set_null;

-- Exact-type CASCADE retains its assignment and binary padding behavior.
create table p_exact_cascade(id binary(4) primary key);
create table c_exact_cascade(
  id int primary key,pid binary(4),
  constraint fk_exact_cascade foreign key(pid) references p_exact_cascade(id) on update cascade
);
insert into p_exact_cascade values(0x41424344);
insert into c_exact_cascade values(1,0x41424344);
update p_exact_cascade set id=0x61 where id=0x41424344;
select hex(id),length(id) from p_exact_cascade;
select id,hex(pid),length(pid) from c_exact_cascade;

-- Binary-family admission is independent of text table collations.
create table p_coll_binary(id binary(4) primary key)
  default charset=utf8mb4 collate=utf8mb4_general_ci;
create table c_coll_binary(
  id int primary key,pid varbinary(8),
  constraint fk_coll_binary foreign key(pid) references p_coll_binary(id)
) default charset=utf8mb4 collate=utf8mb4_bin;
insert into p_coll_binary values(0x61);
insert into c_coll_binary values(1,0x61000000);
insert into c_coll_binary values(2,0x61);
select id,hex(pid),length(pid) from c_coll_binary;

-- Text/BINARY and non-string coercions are not admitted.
create table p_char(id char(4) primary key);
create table c_char_varbinary(id varbinary(4),constraint fk_char_varbinary foreign key(id) references p_char(id));
create table p_int(id int primary key);
create table c_int_varbinary(id varbinary(4),constraint fk_int_varbinary foreign key(id) references p_int(id));

drop database fk_issue_33575;
