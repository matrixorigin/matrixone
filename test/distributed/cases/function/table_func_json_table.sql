-- @suite
-- @case
-- @desc: JSON_TABLE core consumers, policy admission, join predicates and lifecycle
drop database if exists json_table_core;
drop stage if exists json_table_core_stage;
create database json_table_core;
use json_table_core;
set @json_table_saved_mode=@@sql_mode;
set sql_mode='';
-- Constant text, JSON, ordinality, EXISTS and empty-result metadata.
select jt.n from json_table('[1,2]', '$[*]' columns(n int path '$')) jt order by jt.n;
select jt.o,jt.n,jt.present from json_table(cast('[{"n":7},{}]' as json), '$[*]' columns(o for ordinality,n int path '$.n' default '9' on empty,present int exists path '$.n')) jt order by jt.o;
select jt.n from json_table('[]', '$[*]' columns(n int path '$')) jt;
select jt.n from json_table(null, '$[*]' columns(n int path '$')) jt;
-- JSON booleans convert to numbers in both paths and defaults. Quoted booleans still trigger ON ERROR.
select jt.n,jt.i,jt.d,jt.x,jt.d_default,jt.x_null from json_table('[true,false,1,0,"true",null]', '$[*]' columns(n for ordinality,i int path '$' null on error,d double path '$' null on error,x decimal(12,2) path '$' default '99' on error,d_default double path '$' default '99' on error,x_null decimal(12,2) path '$' null on error)) jt order by jt.n;
select jt.d,jt.x from json_table('["false"]', '$[*]' columns(d double path '$' default 'true' on error,x decimal(12,2) path '$' default 'false' on error)) jt;
-- 字符集声明必须保留到输出类型；未声明的 VARCHAR 保持原有行为。
select jt.channel from json_table('["alpha","beta"]', '$[*]' columns(channel varchar(150) path '$')) jt order by jt.channel;
select jt.channel,charset(jt.channel),collation(jt.channel) from json_table('["alpha","beta"]', '$[*]' columns(channel varchar(150) character set utf8mb4 path '$')) jt order by jt.channel;
-- 宽度按字符计算，中文与四字节 Unicode 不应丢失或截断。
select jt.o,jt.v,hex(jt.v),char_length(jt.v) from json_table('["中","😀"]', '$[*]' columns(o for ordinality,v varchar(1) character set utf8mb4 path '$')) jt order by jt.o;
select jt.v from json_table('[{}]', '$[*]' columns(v varchar(4) character set utf8mb4 path '$.v' default '"中😀"' on empty)) jt;
-- 显式列声明独立于连接的字符集和排序规则，执行后恢复会话状态。
set @jt_saved_character_set_connection=@@character_set_connection;
set @jt_saved_collation_connection=@@collation_connection;
set character_set_connection='utf8mb3';
select jt.v,hex(jt.v),charset(jt.v) from json_table('["\\u4e2d","\\ud83d\\ude00"]', '$[*]' columns(v varchar(1) character set utf8mb4 path '$')) jt order by hex(jt.v);
set collation_connection='utf8mb4_bin';
select jt.v,charset(jt.v),collation(jt.v) from json_table('["alpha"]', '$[*]' columns(v varchar(20) character set utf8mb4 path '$')) jt;
set character_set_connection=@jt_saved_character_set_connection;
set collation_connection=@jt_saved_collation_connection;
-- 不支持或空的字符集即使面对空源也必须拒绝。
select jt.v from json_table('[]', '$[*]' columns(v varchar(20) character set latin1 path '$')) jt;
select jt.v from json_table('[]', '$[*]' columns(v varchar(20) character set '' path '$')) jt;
-- LangGraph 的关联 JSON_KEYS 查询必须保留每个 checkpoint 的 key 集。
create table jt_checkpoints(id int,checkpoint json);
insert into jt_checkpoints values(1,'{"channel_versions":{"alpha":1,"beta":2}}'),(2,'{"channel_versions":{"中":3,"😀":4}}');
select c.id,channels.channel from jt_checkpoints c,json_table(json_keys(c.checkpoint,'$.channel_versions'), '$[*]' columns(channel varchar(150) character set utf8mb4 path '$')) as channels order by c.id,hex(channels.channel);
-- Correlated CROSS, ON, USING and NATURAL must not silently become Cartesian.
create table jt_sources(id int,doc text);
insert into jt_sources values(1,'[1,2]'),(2,'[2,3]'),(3,'[]'),(4,null);
-- Independent LEFT JOIN preserves all left rows with an empty or filtered right side.
select t.id,jt.n from jt_sources t left join json_table('[]', '$[*]' columns(n int path '$')) jt on true order by t.id;
select t.id,jt.n from jt_sources t left join json_table('[1,2,2]', '$[*]' columns(n int path '$')) jt on jt.n=t.id order by t.id,jt.n;
select t.id,jt.n from jt_sources t,json_table(t.doc, '$[*]' columns(n int path '$')) jt order by t.id,jt.n;
select t.id,jt.n from jt_sources t join json_table(t.doc, '$[*]' columns(n int path '$')) jt on t.id=jt.n order by t.id,jt.n;
select count(*) as rejected_rows from jt_sources t join json_table(t.doc, '$[*]' columns(n int path '$')) jt on jt.n<0;
select id from jt_sources t join json_table(t.doc, '$[*]' columns(id int path '$')) jt using(id) order by id;
select t.id,jt.ord from jt_sources t left join json_table(t.doc, '$[*]' columns(ord for ordinality,v int path '$.missing' null on empty)) jt on jt.v=jt.v where t.id=1 order by jt.ord;
select id from jt_sources t natural join json_table(t.doc, '$[*]' columns(id int path '$')) jt order by id;
-- Unconditional LEFT preserves empty inputs. Conditional LEFT preserves rows when all candidates fail ON.
select t.id,jt.n from jt_sources t left join json_table(t.doc, '$[*]' columns(n int path '$')) jt on true order by t.id,jt.n;
select t.id,jt.n from jt_sources t left join json_table(t.doc, '$[*]' columns(n int path '$')) jt on jt.n=t.id and jt.n>1 order by t.id,jt.n;
-- The scalar subquery's APPLY predicate captures the enclosing query's key.
select o.id,(select jt.n from jt_sources t left join json_table(t.doc, '$[*]' columns(n int path '$')) jt on jt.n=o.id where t.id=1) as n from jt_sources o order by o.id;
insert into jt_sources values(5,concat('[',repeat('null,',8192),'5]')),(6,concat('[',repeat('null,',8192),'null]'));
select t.id,jt.n from jt_sources t left join json_table(t.doc, '$[*]' columns(n int path '$')) jt on jt.n=t.id where t.id>=5 order by t.id;
-- Reverse policy order warns once per column during parsing or PREPARE.
select jt.n from json_table('[1]', '$[*]' columns(n int path '$' null on error null on empty)) jt;
show warnings;
select jt.n from json_table('[]', '$[*]' columns(n int path '$' null on error null on empty)) jt;
show warnings;
select jt.n from json_table('[1]', '$[*]' columns(n int path '$' null on empty null on error)) jt;
show warnings;
select jt.n,jt.v from json_table('[1]', '$[*]' columns(n int path '$' null on error null on empty, nested path '$' columns(v int path '$' null on error null on empty))) jt;
show count(*) warnings;
show warnings;
prepare jt_policy from 'select jt.n from json_table(''[1]'', ''$[*]'' columns(n int path ''$'' null on error null on empty)) jt';
show warnings;
execute jt_policy;
show warnings;
deallocate prepare jt_policy;
-- Quoted column names survive star expansion and replay of the exported definition.
create view jt_values_view as select * from json_table('[1]', '$[*]' columns(`a-b` int path '$')) jt;
select `a-b` as n from jt_values_view;
set @jt_replay_sql=(select concat('create view jt_values_replay as ',view_definition) from information_schema.views where table_schema=database() and table_name='jt_values_view');
prepare jt_replay from @jt_replay_sql;
execute jt_replay;
deallocate prepare jt_replay;
select `a-b` as n from jt_values_replay;
drop view jt_values_replay;
set @jt_replay_sql=null;
-- Default admission cannot depend on whether a source row will be emitted.
select jt.n from json_table('[{}]', '$[*]' columns(n int path '$.n' default '7' on empty)) jt;
select jt.n from json_table('["bad"]', '$[*]' columns(n int path '$' default '8' on error)) jt;
select jt.n from json_table('["bad"]', '$[*]' columns(n int path '$' null on error)) jt;
select jt.n from json_table('[]', '$[*]' columns(n int path '$' default '"bad"' on empty)) jt;
select jt.n from json_table('[]', '$[*]' columns(n tinyint path '$' default '300' on error)) jt;
select jt.n from json_table('[]', '$[*]' columns(n int path '$' default '{}' on error)) jt;
select jt.n from json_table('[]', '$[*]' columns(n int path '$' default 'invalid' on empty)) jt;
select jt.n from json_table('invalid', '$[*]' columns(n int path '$')) jt;
select jt.n from json_table('["bad"]', '$[*]' columns(n int path '$' error on error)) jt;
select jt.n from json_table('[4]', '$[*]' columns(n int path '$')) jt;
-- Nested siblings add rows; defaults must not fill unmatched nested sources.
select jt.a,jt.b from json_table('{"a":[],"b":[10,20]}', '$' columns(nested path '$.a[*]' columns(a int path '$' default '7' on empty),nested path '$.b[*]' columns(b int path '$'))) jt order by jt.b;
select jt.a,jt.b from json_table('{"a":[],"b":[]}', '$' columns(nested path '$.a[*]' columns(a int path '$' default '7' on empty),nested path '$.b[*]' columns(b int path '$'))) jt;
-- Each prepared EXECUTE starts a fresh document/diagnostic generation.
prepare jt_stmt from 'select jt.n from json_table(?, ''$[*]'' columns(n int path ''$'')) jt order by jt.n';
set @jt_doc='[5,6]';
execute jt_stmt using @jt_doc;
set @jt_doc='[7]';
execute jt_stmt using @jt_doc;
deallocate prepare jt_stmt;
-- 带字符集声明的预处理语句重复执行仍保留字符值与类型元数据。
prepare jt_charset_stmt from 'select jt.v,charset(jt.v) from json_table(?, ''$[*]'' columns(v varchar(4) character set utf8mb4 path ''$'')) jt';
set @jt_doc='["中"]';
execute jt_charset_stmt using @jt_doc;
set @jt_doc='["😀"]';
execute jt_charset_stmt using @jt_doc;
deallocate prepare jt_charset_stmt;
-- Pruned JSON_TABLE columns must retain diagnostics and policy actions.
select jt.n from json_table('[{"waste":"ab","number":1},{"waste":"中","number":2}]', '$[*]' columns(s varchar(2) path '$.waste',t text path '$.waste',i bigint path '$.number',f double path '$.number',n for ordinality)) jt order by jt.n;
show warnings;
select jt.n from json_table('[1.25,2.75]', '$[*]' columns(v decimal(3,1) path '$',n for ordinality)) jt limit 1;
show warnings;
select jt.n from json_table('["a","ab"]', '$[*]' columns(v varchar(1) path '$' null on error,n for ordinality)) jt;
select jt.n from json_table('[1,1.25]', '$[*]' columns(v bigint path '$' null on error,n for ordinality)) jt;
select jt.n from json_table('[{}]', '$[*]' columns(v bigint path '$.v' error on empty,n for ordinality)) jt;
select jt.n from json_table('["bad"]', '$[*]' columns(v bigint path '$' error on error,n for ordinality)) jt;
-- Successful early LIMIT retains exactly one local column truncation warning.
select jt.v from json_table('[1.25,2.75]', '$[*]' columns(v decimal(3,1) path '$')) jt limit 1;
show count(*) warnings;
show warnings;
select jt.v from json_table('[1.25,2.75]', '$[*]' columns(v decimal(3,1) path '$')) jt;
show count(*) warnings;
-- Scalar edges without a verified MySQL policy fail closed, not NULL ON ERROR.
select jt.v from json_table('["ab"]', '$[*]' columns(v varchar(1) path '$' null on error)) jt;
select jt.v from json_table('[1.25]', '$[*]' columns(v int path '$' null on error)) jt;
select jt.v from json_table('[]', '$[*]' columns(v int path '$' default '1.25' on empty)) jt;
-- One committed warning across output batches and no retained presentation list.
set @jt_saved_max_error_count=@@max_error_count;
set max_error_count=0;
select count(*) as rows_seen,min(jt.v) as minimum,max(jt.v) as maximum from json_table(concat('[',repeat('1.25,',8192),'1.25]'), '$[*]' columns(v decimal(3,1) path '$')) jt;
show count(*) warnings;
show warnings;
set max_error_count=@jt_saved_max_error_count;
-- A failed attempt discards warnings even after the first successful output batch.
select sum(jt.v) from json_table(concat('[',repeat('1.25,',8192),'{}]'), '$[*]' columns(v decimal(3,1) path '$' error on error)) jt;
show count(*) warnings;
show warnings;
-- Same column name in two distinct function occurrences has two local identities.
select a.v,b.v from json_table('[1.25]', '$[*]' columns(v decimal(3,1) path '$')) a,json_table('[2.75]', '$[*]' columns(v decimal(3,1) path '$')) b;
show count(*) warnings;
-- Correct string literal bytes under both modes, without CAST in PATH/DEFAULT.
select hex(jt.v) as encoded from json_table('{}', '$' columns(v varchar(20) path '$.missing' default '"a\\\\b''c"' on empty)) jt;
select jt.n from json_table(json_object('a\\b''c',7), '$."a\\\\b''c"' columns(n int path '$')) jt;
-- Star expansion preserves string tokens under the view's own SQL mode.
create view jt_literal_view as select * from json_table(json_object('a\\b''c',json_object('a\\b''c',7)), '$."a\\\\b''c"' columns(n int path '$."a\\\\b''c"',v varchar(20) path '$.missing' default '"a\\\\b''c/*keep*/"' on empty)) jt;
set @jt_replay_sql=(select concat('create view jt_literal_replay as ',view_definition) from information_schema.views where table_schema=database() and table_name='jt_literal_view');
set sql_mode='NO_BACKSLASH_ESCAPES,ANSI_QUOTES';
prepare jt_replay from @jt_replay_sql;
execute jt_replay;
deallocate prepare jt_replay;
select n,hex(v) as encoded from jt_literal_replay;
drop view jt_literal_replay;
select hex(jt.v) as encoded from json_table('{}', '$' columns(v varchar(20) path '$.missing' default '"a\\b''c"' on empty)) jt;
select jt.n from json_table(json_object('a\b''c',7), '$."a\\b''c"' columns(n int path '$')) jt;
select n,hex(v) as encoded from jt_literal_view;
alter view jt_literal_view as select * from json_table(json_object('a\b''c',json_object('a\b''c',8)), '$."a\\b''c"' columns(n int path '$."a\\b''c"',v varchar(20) path '$.missing' default '"a\\b''c/*keep*/"' on empty)) jt;
set @jt_replay_sql=(select concat('create view jt_literal_replay as ',view_definition) from information_schema.views where table_schema=database() and table_name='jt_literal_view');
set sql_mode='';
prepare jt_replay from @jt_replay_sql;
execute jt_replay;
deallocate prepare jt_replay;
select n,hex(v) as encoded from jt_literal_replay;
drop view jt_literal_replay;
set @jt_replay_sql=null;
select n,hex(v) as encoded from jt_literal_view;
-- A source literal beyond VARCHAR width survives CREATE and ALTER view replay.
set sql_mode='NO_BACKSLASH_ESCAPES';
set @jt_long_doc=concat('["\n","',repeat('x',65536),'",7]');
set @jt_long_source=concat('json_table(''',@jt_long_doc,''', ''$[2]'' columns(n int path ''$'')) jt');
set @jt_long_sql=concat('create view jt_long_view as select * from ',@jt_long_source);
prepare jt_long from @jt_long_sql;
execute jt_long;
deallocate prepare jt_long;
select n from jt_long_view;
set @jt_long_sql=concat('alter view jt_long_view as select * from ',replace(@jt_long_source,',7]',',8]'));
prepare jt_long from @jt_long_sql;
execute jt_long;
deallocate prepare jt_long;
set sql_mode='';
select n from jt_long_view;
drop view jt_long_view;
set @jt_long_doc=null,@jt_long_source=null,@jt_long_sql=null;
-- Direct and correlated stage-DATALINK, plus reader failure and next-query health.
create view jt_comment_literal as select jt.v from json_table('{}', '$' columns(v varchar(20) path '$.missing' default '"a/*keep*/b"' on empty)) jt;
select hex(v) as encoded from jt_comment_literal;
drop view jt_comment_literal;
-- Clone and snapshot replay use the view's creation SQL mode.
drop snapshot if exists jt_view_replay_snap;
drop database if exists jt_view_replay_src;
drop database if exists jt_view_replay_copy;
create database jt_view_replay_src;
create table jt_view_replay_src.t(id int primary key);
insert into jt_view_replay_src.t values (1);
set sql_mode='NO_BACKSLASH_ESCAPES,ANSI_QUOTES';
create view jt_view_replay_src.v as select jt.v from jt_view_replay_src.t, json_table('{}', '$' columns(v varchar(20) path '$.missing' default '"a\\b"' on empty)) jt;
set sql_mode='';
select hex(v) as encoded from jt_view_replay_src.v;
create database jt_view_replay_copy clone jt_view_replay_src;
select hex(v) as encoded from jt_view_replay_copy.v;
create snapshot jt_view_replay_snap for database jt_view_replay_src;
drop view jt_view_replay_src.v;
restore database sys.jt_view_replay_src{snapshot="jt_view_replay_snap"};
select hex(v) as encoded from jt_view_replay_src.v;
set sql_mode='NO_BACKSLASH_ESCAPES,ANSI_QUOTES';
set @jt_replay_sql=(select concat('create view jt_restored_replay as ',view_definition) from information_schema.views where table_schema='jt_view_replay_src' and table_name='v');
prepare jt_replay from @jt_replay_sql;
execute jt_replay;
deallocate prepare jt_replay;
select hex(v) as encoded from jt_restored_replay;
drop view jt_restored_replay;
set @jt_replay_sql=null;
set sql_mode='';
drop snapshot jt_view_replay_snap;
drop database jt_view_replay_copy;
drop database jt_view_replay_src;
create stage json_table_core_stage url='file://$resources/json_table/';
select jt.n from json_table(cast('stage://json_table_core_stage/input.json' as datalink), '$[*]' columns(n int path '$')) jt order by jt.n;
create table jt_links(id int,doc datalink);
insert into jt_links values(1,cast('stage://json_table_core_stage/input.json' as datalink));
select t.id,jt.n from jt_links t,json_table(t.doc, '$[*]' columns(n int path '$')) jt order by t.id,jt.n;
select jt.n from json_table(cast('stage://json_table_core_stage/missing.json' as datalink), '$[*]' columns(n int path '$' null on error)) jt;
select jt.n from json_table('[8]', '$[*]' columns(n int path '$')) jt;
set sql_mode=@json_table_saved_mode;
drop stage json_table_core_stage;
drop database json_table_core;
