drop database if exists fk_issue_33573;
create database fk_issue_33573;
use fk_issue_33573;
set foreign_key_checks = 1;

-- Issue 33573: the original composite CHAR/VARCHAR reproduction.
create table p(x int, y char(10), primary key(x,y));
insert into p values(1,'a');
create table c(
  id int primary key,a int,b varchar(10),
  constraint fk foreign key(a,b) references p(x,y)
);
insert into c values(1,1,'a         ');
insert into c values(2,1,'b         ');
select id,a,cast(b as char),length(b) from c order by id;
select count(*) as surviving_rows from c;

-- A multi-row statement is atomic when its later row is an orphan.
insert into c values(3,1,'a'),(4,1,'orphan');
select id,a,cast(b as char),length(b) from c order by id;

-- Referencing the composite key in the wrong order must still fail.
create table c_wrong_prefix(
  id int primary key,a int,b varchar(10),
  constraint fk_wrong_prefix foreign key(a,b) references p(y,x)
);
select count(*) as wrong_prefix_tables from information_schema.tables
where table_schema='fk_issue_33573' and table_name='c_wrong_prefix';

-- Wider children are compared without truncating spaces or nonspace bytes.
create table p_overlong(y char(4) primary key);
insert into p_overlong values('a');
create table c_overlong(
  id int primary key,y varchar(8),
  constraint fk_overlong foreign key(y) references p_overlong(y)
);
insert into c_overlong values(1,'a       ');
insert into c_overlong values(2,'abcdefgh');
select id,cast(y as char),length(y) from c_overlong order by id;

-- Child UPDATE, NULL, and parent RESTRICT enforcement use the admitted FK.
update c set b='a         ' where id=1;
update c set b='orphan' where id=1;
select id,a,cast(b as char),length(b) from c order by id;
insert into c values(5,1,null);
select id,a,cast(b as char),length(b) from c order by id;
delete from p where x=1;
update p set y='z' where x=1;
select x,cast(y as char),length(y) from p;
select id,a,cast(b as char),length(b) from c order by id;

-- Ordinary and optimized parent lookups observe the same CHAR padding rules.
select x from p where x=1 and y='a';
select x from p force index(primary) where x=1 and y='a';

-- Reverse direction and different widths: VARCHAR parent, CHAR child.
create table p_reverse(y varchar(10) primary key);
insert into p_reverse values('a');
create table c_reverse(
  id int primary key,y char(20),
  constraint fk_reverse foreign key(y) references p_reverse(y)
);
insert into c_reverse values(1,'a         ');
insert into c_reverse values(2,'b');
select id,cast(y as char),length(y) from c_reverse order by id;

-- Exact-type and different-width controls.
create table p_exact_char(y char(10) primary key);
insert into p_exact_char values('a');
create table c_exact_char(
  id int primary key,y char(20),
  constraint fk_exact_char foreign key(y) references p_exact_char(y)
);
insert into c_exact_char values(1,'a');
insert into c_exact_char values(2,'b');
select id from c_exact_char order by id;
create table p_exact_varchar(y varchar(10) primary key);
insert into p_exact_varchar values('a');
create table c_exact_varchar(
  id int primary key,y varchar(20),
  constraint fk_exact_varchar foreign key(y) references p_exact_varchar(y)
);
insert into c_exact_varchar values(1,'a');
insert into c_exact_varchar values(2,'b');
select id from c_exact_varchar order by id;

-- ALTER ADD follows the same endpoint admission and enforcement path.
create table p_alter(y char(4) primary key);
insert into p_alter values('a');
create table c_alter(id int primary key,y varchar(8));
alter table c_alter add constraint fk_alter foreign key(y) references p_alter(y);
insert into c_alter values(1,'a');
insert into c_alter values(2,'b');
select id,cast(y as char),length(y) from c_alter order by id;
create table p_alter_reverse(y varchar(4) primary key);
insert into p_alter_reverse values('a');
create table c_alter_reverse(id int primary key,y char(8));
alter table c_alter_reverse add constraint fk_alter_reverse foreign key(y) references p_alter_reverse(y);
insert into c_alter_reverse values(1,'a');
insert into c_alter_reverse values(2,'b');
select id,cast(y as char),length(y) from c_alter_reverse order by id;

-- Nonempty ALTER ADD accepts padded matches and rejects real orphans atomically.
create table p_alter_nonempty(id char(10) primary key);
insert into p_alter_nonempty values('a');
create table c_alter_nonempty(id int primary key,pid varchar(10));
insert into c_alter_nonempty values(1,'a         ');
alter table c_alter_nonempty add constraint fk_alter_nonempty foreign key(pid) references p_alter_nonempty(id);
select count(*) as nonempty_constraint from information_schema.table_constraints
where table_schema='fk_issue_33573' and table_name='c_alter_nonempty'
and constraint_name='fk_alter_nonempty' and constraint_type='FOREIGN KEY';
select id,hex(pid),length(pid) from c_alter_nonempty;
create table c_alter_nonempty_orphan(id int primary key,pid varchar(10));
insert into c_alter_nonempty_orphan values(1,'a         '),(2,'b         ');
alter table c_alter_nonempty_orphan add constraint fk_alter_nonempty_orphan foreign key(pid) references p_alter_nonempty(id);
select count(*) as orphan_constraint from information_schema.table_constraints
where table_schema='fk_issue_33573' and table_name='c_alter_nonempty_orphan'
and constraint_name='fk_alter_nonempty_orphan' and constraint_type='FOREIGN KEY';
select id,hex(pid),length(pid) from c_alter_nonempty_orphan order by id;
create table p_alter_null(x int,y char(10),primary key(x,y));
insert into p_alter_null values(1,'a');
create table c_alter_null(id int primary key,a int,b varchar(10));
insert into c_alter_null values(1,1,'a         '),(2,999,null);
alter table c_alter_null add constraint fk_alter_null foreign key(a,b) references p_alter_null(x,y);
select count(*) as null_constraint from information_schema.table_constraints
where table_schema='fk_issue_33573' and table_name='c_alter_null'
and constraint_name='fk_alter_null' and constraint_type='FOREIGN KEY';
select id,a,hex(b),length(b) from c_alter_null order by id;
create table t_alter_self(id char(10) primary key,parent_id varchar(10));
insert into t_alter_self values('a',null),('b','a         ');
alter table t_alter_self add constraint fk_alter_self foreign key(parent_id) references t_alter_self(id);
select count(*) as self_constraint from information_schema.table_constraints
where table_schema='fk_issue_33573' and table_name='t_alter_self'
and constraint_name='fk_alter_self' and constraint_type='FOREIGN KEY';
select hex(id),hex(parent_id),length(parent_id) from t_alter_self order by id;
create table t_alter_self_orphan(id char(10) primary key,parent_id varchar(10));
insert into t_alter_self_orphan values('a',null),('b','orphan');
alter table t_alter_self_orphan add constraint fk_alter_self_orphan foreign key(parent_id) references t_alter_self_orphan(id);
select count(*) as self_orphan_constraint from information_schema.table_constraints
where table_schema='fk_issue_33573' and table_name='t_alter_self_orphan'
and constraint_name='fk_alter_self_orphan' and constraint_type='FOREIGN KEY';
select hex(id),hex(parent_id),length(parent_id) from t_alter_self_orphan order by id;

-- Parent UPDATE SET NULL must match a padded child and clear it atomically.
create table p_update_set_null(id char(10) primary key);
create table c_update_set_null(
  id int primary key,pid varchar(10),
  constraint fk_update_set_null foreign key(pid) references p_update_set_null(id) on update set null
);
insert into p_update_set_null values('a');
insert into c_update_set_null values(1,'a         ');
update p_update_set_null set id='z' where id='a';
select hex(id),length(id),cast(id as char) from p_update_set_null;
select id,hex(pid),length(pid),pid is null as is_null from c_update_set_null;
select count(*) as orphan_count from c_update_set_null c
where c.pid is not null and not exists (
  select 1 from p_update_set_null p where rtrim(p.id)=rtrim(c.pid)
);

-- Mixed CASCADE retains the existing row-closure guard and fails atomically.
create table p_update_cascade(id char(10) primary key);
create table c_update_cascade(
  id int primary key,pid varchar(10),
  constraint fk_update_cascade foreign key(pid) references p_update_cascade(id) on update cascade
);
insert into p_update_cascade values('a');
insert into c_update_cascade values(1,'a         ');
update p_update_cascade set id='z' where id='a';
select hex(id),length(id),cast(id as char) from p_update_cascade;
select id,hex(pid),length(pid) from c_update_cascade;
create table p_update_cascade_wide(id varchar(20) primary key);
create table c_update_cascade_wide(
  id int primary key,pid char(10),
  constraint fk_update_cascade_wide foreign key(pid) references p_update_cascade_wide(id) on update cascade
);
insert into p_update_cascade_wide values('a');
insert into c_update_cascade_wide values(1,'a');
update p_update_cascade_wide set id='123456789012345' where id='a';
select hex(id),length(id) from p_update_cascade_wide;
select id,hex(pid),length(pid) from c_update_cascade_wide;

-- DELETE CASCADE and SET NULL use the same padded endpoint match.
create table p_delete_cascade(id char(10) primary key);
create table c_delete_cascade(
  id int primary key,pid varchar(10),
  constraint fk_delete_cascade foreign key(pid) references p_delete_cascade(id) on delete cascade
);
insert into p_delete_cascade values('a');
insert into c_delete_cascade values(1,'a         ');
delete from p_delete_cascade where id='a';
select count(*) as parent_count from p_delete_cascade;
select count(*) as child_count from c_delete_cascade;
create table p_delete_set_null(id char(10) primary key);
create table c_delete_set_null(
  id int primary key,pid varchar(10),
  constraint fk_delete_set_null foreign key(pid) references p_delete_set_null(id) on delete set null
);
insert into p_delete_set_null values('a');
insert into c_delete_set_null values(1,'a         ');
delete from p_delete_set_null where id='a';
select count(*) as parent_count from p_delete_set_null;
select id,hex(pid),length(pid),pid is null as is_null from c_delete_set_null;

-- Exact-type parent mutations retain their original behavior.
create table p_exact_set_null(id char(10) primary key);
create table c_exact_set_null(
  id int primary key,pid char(10),
  constraint fk_exact_set_null foreign key(pid) references p_exact_set_null(id) on update set null
);
insert into p_exact_set_null values('a');
insert into c_exact_set_null values(1,'a');
update p_exact_set_null set id='z' where id='a';
select id,hex(pid),length(pid),pid is null as is_null from c_exact_set_null;
create table p_exact_cascade(id char(10) primary key);
create table c_exact_cascade(
  id int primary key,pid char(10),
  constraint fk_exact_cascade foreign key(pid) references p_exact_cascade(id) on update cascade
);
insert into p_exact_cascade values('a');
insert into c_exact_cascade values(1,'a');
update p_exact_cascade set id='z' where id='a';
select hex(id),length(id),cast(id as char) from p_exact_cascade;
select id,hex(pid),length(pid),cast(pid as char) from c_exact_cascade;

-- Mixed nonbinary text endpoints require matching resolved collations.
create table p_coll_char_general(id char(10) collate utf8mb4_general_ci primary key);
insert into p_coll_char_general values('a');
create table c_coll_char_mismatch(
  id int primary key,pid varchar(10) collate utf8mb4_bin,
  constraint fk_coll_char foreign key(pid) references p_coll_char_general(id)
);
select count(*) as char_mismatch_tables from information_schema.tables
where table_schema='fk_issue_33573' and table_name='c_coll_char_mismatch';
create table p_coll_varchar_general(id varchar(10) collate utf8mb4_general_ci primary key);
create table c_coll_varchar_mismatch(
  id int primary key,pid char(10) collate utf8mb4_bin,
  constraint fk_coll_varchar foreign key(pid) references p_coll_varchar_general(id)
);
select count(*) as varchar_mismatch_tables from information_schema.tables
where table_schema='fk_issue_33573' and table_name='c_coll_varchar_mismatch';
create table t_coll_self_mismatch(
  id char(10) collate utf8mb4_general_ci primary key,
  parent_id varchar(10) collate utf8mb4_bin,
  constraint fk_coll_self foreign key(parent_id) references t_coll_self_mismatch(id)
);
select count(*) as self_mismatch_tables from information_schema.tables
where table_schema='fk_issue_33573' and table_name='t_coll_self_mismatch';

-- Resolved table defaults are checked even without column-level COLLATE.
create table p_coll_default_general(id char(10) primary key)
  default charset=utf8mb4 collate=utf8mb4_general_ci;
create table c_coll_default_mismatch(
  id int primary key,pid varchar(10),
  constraint fk_coll_default foreign key(pid) references p_coll_default_general(id)
) default charset=utf8mb4 collate=utf8mb4_bin;
select count(*) as default_mismatch_tables from information_schema.tables
where table_schema='fk_issue_33573' and table_name='c_coll_default_mismatch';

-- Explicit matching collations work in both directions and preserve actions.
create table p_coll_bin_char(id char(10) collate utf8mb4_bin primary key);
create table c_coll_bin_char(
  id int primary key,pid varchar(10) collate utf8mb4_bin,
  constraint fk_coll_bin_char foreign key(pid) references p_coll_bin_char(id) on update set null
);
insert into p_coll_bin_char values('a');
insert into c_coll_bin_char values(1,'a         ');
update p_coll_bin_char set id='z' where id='a';
select hex(id),length(id) from p_coll_bin_char;
select id,hex(pid),length(pid),pid is null as is_null from c_coll_bin_char;
create table p_coll_bin_varchar(id varchar(10) collate utf8mb4_bin primary key);
create table c_coll_bin_varchar(
  id int primary key,pid char(10) collate utf8mb4_bin,
  constraint fk_coll_bin_varchar foreign key(pid) references p_coll_bin_varchar(id) on delete cascade
);
insert into p_coll_bin_varchar values('a');
insert into c_coll_bin_varchar values(1,'a');
delete from p_coll_bin_varchar where id='a';
select count(*) as parent_count from p_coll_bin_varchar;
select count(*) as child_count from c_coll_bin_varchar;

-- Matching resolved defaults retain padding and orphan enforcement.
create table p_coll_default_bin(id char(10) primary key)
  default charset=utf8mb4 collate=utf8mb4_bin;
create table c_coll_default_bin(
  id int primary key,pid varchar(10),
  constraint fk_coll_default_bin foreign key(pid) references p_coll_default_bin(id)
) default charset=utf8mb4 collate=utf8mb4_bin;
insert into p_coll_default_bin values('a');
insert into c_coll_default_bin values(1,'a         ');
insert into c_coll_default_bin values(2,'b');
select id,hex(pid),length(pid) from c_coll_default_bin;
select table_name,column_name,collation_name from information_schema.columns
where table_schema='fk_issue_33573'
and table_name in ('p_coll_default_bin','c_coll_default_bin')
and data_type in ('char','varchar') order by table_name,column_name;

-- ALTER/copy rejects mismatches without a partial constraint and accepts matches.
create table c_coll_alter_mismatch(
  id int primary key,pid varchar(10) collate utf8mb4_bin
);
insert into c_coll_alter_mismatch values(1,'a         ');
alter table c_coll_alter_mismatch add constraint fk_coll_alter_mismatch
  foreign key(pid) references p_coll_char_general(id);
select count(*) as alter_mismatch_constraints from information_schema.table_constraints
where table_schema='fk_issue_33573' and table_name='c_coll_alter_mismatch'
and constraint_name='fk_coll_alter_mismatch' and constraint_type='FOREIGN KEY';
select id,hex(pid),length(pid) from c_coll_alter_mismatch;
create table p_coll_alter_bin(id char(10) collate utf8mb4_bin primary key);
insert into p_coll_alter_bin values('a');
create table c_coll_alter_match(
  id int primary key,pid varchar(10) collate utf8mb4_bin
);
insert into c_coll_alter_match values(1,'a         ');
alter table c_coll_alter_match add constraint fk_coll_alter_match
  foreign key(pid) references p_coll_alter_bin(id);
select count(*) as alter_match_constraints from information_schema.table_constraints
where table_schema='fk_issue_33573' and table_name='c_coll_alter_match'
and constraint_name='fk_coll_alter_match' and constraint_type='FOREIGN KEY';
insert into c_coll_alter_match values(2,'b');
select id,hex(pid),length(pid) from c_coll_alter_match;

-- RuneX storage retains the declared CHAR/VARCHAR endpoint identities.
set @saved_map_short_char_type=@@session.map_short_char_type;
set session map_short_char_type=1;
create table p_rune_char(y char(2) primary key);
insert into p_rune_char values('a');
create table c_rune_varchar(
  id int primary key,y varchar(4),
  constraint fk_rune_varchar foreign key(y) references p_rune_char(y)
);
insert into c_rune_varchar values(1,'a');
insert into c_rune_varchar values(2,'b');
select id from c_rune_varchar order by id;
select column_name,data_type from information_schema.columns
where table_schema='fk_issue_33573' and table_name='c_rune_varchar'
order by ordinal_position;
create table p_rune_varchar(y varchar(2) primary key);
insert into p_rune_varchar values('a');
create table c_rune_char(
  id int primary key,y char(4),
  constraint fk_rune_char foreign key(y) references p_rune_varchar(y)
);
insert into c_rune_char values(1,'a');
insert into c_rune_char values(2,'b');
select id from c_rune_char order by id;
select column_name,data_type from information_schema.columns
where table_schema='fk_issue_33573' and table_name='c_rune_char'
order by ordinal_position;
set session map_short_char_type=@saved_map_short_char_type;

-- Cross-family and non-string coercions are not admitted.
create table p_int(id int primary key);
create table c_int_varchar(id varchar(4),constraint fk_int_varchar foreign key(id) references p_int(id));
create table p_binary(id binary(4) primary key);
create table c_char_binary(id varchar(4),constraint fk_char_binary foreign key(id) references p_binary(id));

drop database fk_issue_33573;
