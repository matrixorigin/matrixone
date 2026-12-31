-- #36677: value-returning metadata must not expose SQL literal escaping.
-- SHOW CREATE remains replayable SQL; defaults and index comments are unchanged.
drop database if exists comment_value_36677;
create database comment_value_36677;
use comment_value_36677;
set @comment_value_saved_mode = @@sql_mode;
set sql_mode = 'STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION';
create table t (id int primary key, v varchar(30) default 'it''s' comment 'it''s', key ix(v) comment 'it''s') comment='O''Brien';
insert into t(id) values(1);
select hex(column_comment) from information_schema.columns where table_schema=database() and table_name='t' and column_name='v';
select hex(table_comment) from information_schema.tables where table_schema=database() and table_name='t';
select hex(index_comment) from information_schema.statistics where table_schema=database() and table_name='t' and index_name='ix';
select hex(v) from t;
show full columns from t;
show create table t;
alter table t add pad int default 2 first;
select hex(column_comment) from information_schema.columns where table_schema=database() and table_name='t' and column_name='v';
select hex(table_comment) from information_schema.tables where table_schema=database() and table_name='t';
create table replay like t;
select hex(column_comment) from information_schema.columns where table_schema=database() and table_name='replay' and column_name='v';
select hex(table_comment) from information_schema.tables where table_schema=database() and table_name='replay';
set sql_mode = 'STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION,NO_BACKSLASH_ESCAPES';
alter table t modify v varchar(40) default 'it''s' comment '中文''\edge';
alter table t comment='''''end';
select hex(column_comment) from information_schema.columns where table_schema=database() and table_name='t' and column_name='v';
select hex(table_comment) from information_schema.tables where table_schema=database() and table_name='t';
select hex(index_comment) from information_schema.statistics where table_schema=database() and table_name='t' and index_name='ix';
select hex(v) from t;
show create table t;
create table empty_comments(id int comment '') comment='';
select hex(column_comment) from information_schema.columns where table_schema=database() and table_name='empty_comments' and column_name='id';
select hex(table_comment) from information_schema.tables where table_schema=database() and table_name='empty_comments';
-- Decoding comment values must not change the comparison domain or existing
-- bytewise grouping of comments that do not contain apostrophes.
create table case_comments(a int comment 'Ab',b int comment 'ab',c int comment 'ab ');
select column_name,hex(column_comment),column_comment='ab',column_comment='ab ',collation(column_comment) from information_schema.columns where table_schema=database() and table_name='case_comments' and column_name in('a','b','c') order by column_name;
select count(distinct column_comment) from information_schema.columns where table_schema=database() and table_name='case_comments' and column_name in('a','b','c');
set sql_mode = @comment_value_saved_mode;
drop database comment_value_36677;
-- No fixture objects remain before the next BVT case or same-instance repeat.
select count(*) from mo_catalog.mo_database where datname='comment_value_36677';
