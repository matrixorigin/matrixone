-- UPDATE DEFAULT stores zero and leaves the next generated value available.
drop table if exists ai_update_default;
create table ai_update_default (id int auto_increment primary key, v int);
insert into ai_update_default (v) values (10);
update ai_update_default set id = default where id = 1;
select id, v from ai_update_default;
insert into ai_update_default (v) values (20);
select id, v from ai_update_default order by id;

-- A conflicting update fails and INSERT DEFAULT still generates an ID.
update ai_update_default set id = default where id = 2;
select id, v from ai_update_default order by id;
insert into ai_update_default values (default, 30);
select id, v from ai_update_default order by id;
drop table ai_update_default;

-- A later assignment reads the zero from the preceding assignment.
drop table if exists ai_update_default_sequential;
create table ai_update_default_sequential (id bigint unsigned auto_increment primary key, v bigint unsigned);
insert into ai_update_default_sequential (v) values (10);
update ai_update_default_sequential set id = default, v = id where id = 1;
select id, v from ai_update_default_sequential;
drop table ai_update_default_sequential;

-- UPDATE IGNORE stores zero and skips a row that conflicts with that key.
drop table if exists ai_update_default_ignore;
create table ai_update_default_ignore (id int auto_increment primary key, v int);
insert into ai_update_default_ignore (v) values (10);
update ignore ai_update_default_ignore set id = default where id = 1;
insert into ai_update_default_ignore (v) values (20);
select id, v from ai_update_default_ignore order by id;
update ignore ai_update_default_ignore set id = default where id = 2;
select id, v from ai_update_default_ignore order by id;
drop table ai_update_default_ignore;

-- A joined update applies both the auto-increment and ordinary defaults.
drop table if exists ai_update_default_join, ai_update_default_source;
create table ai_update_default_join (id int auto_increment primary key, v int default 7);
create table ai_update_default_source (id int primary key);
insert into ai_update_default_join (v) values (10);
insert into ai_update_default_source values (1);
update ai_update_default_join t join ai_update_default_source s on t.id = s.id
set t.id = default, t.v = default;
select id, v from ai_update_default_join;
drop table ai_update_default_join, ai_update_default_source;
