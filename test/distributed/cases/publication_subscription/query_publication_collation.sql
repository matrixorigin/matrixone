drop publication if exists query_collation_projection;
drop database if exists query_collation_source;
drop account if exists query_collation_reader;
create account query_collation_reader admin_name 'admin' identified by '111';

create database query_collation_source;
create table query_collation_source.source_columns (
    legacy_text varchar(10),
    charset_text varchar(10) character set utf8mb4,
    binary_text varchar(10) collate utf8mb4_bin,
    legacy_enum enum('red','blue'),
    binary_enum enum('red','blue') collate utf8mb4_bin,
    general_enum enum('red','blue') collate utf8mb4_general_ci,
    amount int primary key
);
insert into query_collation_source.source_columns values ('x','x','x','red','red','red',1);

-- 普通源表为两种元数据查询分别提供对照。
select column_name, character_set_name, collation_name from information_schema.columns
    where table_schema = 'query_collation_source' and table_name = 'source_columns' order by ordinal_position;
show full columns from query_collation_source.source_columns;

create publication query_collation_projection database query_collation_source query
    (select legacy_text, charset_text, binary_text, legacy_enum, binary_enum, general_enum, amount from source_columns)
    account query_collation_reader;

-- @session:id=1&user=query_collation_reader:admin&password=111
create database query_collation_sub from sys publication query_collation_projection;
select column_name, character_set_name, collation_name from information_schema.columns
    where table_schema = 'query_collation_sub' and table_name = 'query_collation_projection' order by ordinal_position;
show full columns from query_collation_sub.query_collation_projection;
select amount from query_collation_sub.query_collation_projection where binary_enum = 'RED';
select amount from query_collation_sub.query_collation_projection where general_enum = 'RED';
drop database query_collation_sub;
-- @session

drop publication query_collation_projection;
drop database query_collation_source;
drop account query_collation_reader;
