-- 4.2.9 keeps U+A7CB (Ɤ) and U+0264 (ɤ) distinct. Both the compile and match
-- phases must keep using Unicode 15.0 even when the Go toolchain changes.
select hex(lower('Ɤ')), hex(upper('ɤ')), field('ɤ','Ɤ'), instr('Ɤ','ɤ'), locate('ɤ','Ɤ');
select 'ɤ' ilike 'Ɤ', 'ɤx' ilike 'Ɤ%' escape '#', 'Σ' ilike 'ς';
select regexp_like('ɤ','^Ɤ$','i'), regexp_like('ς','^Σ$','i'), regexp_like('Ᲊ','^\\p{L}$'), regexp_like('Σ','^\\p{L}$');
select lower(cast(null as varchar)), regexp_like(cast(null as varchar),'^a$','i'), cast(null as varchar) ilike 'a%';

drop database if exists sql_unicode15;
create database sql_unicode15;
use sql_unicode15;
create table `Ɤ` (id int primary key, `Ɤ` int, `ɤ` int);
create table `ɤ` (id int primary key, value int);
insert into `Ɤ` values (1,11,99),(2,12,100);
insert into `ɤ` values (1,91);
select `ɤ`,`Ɤ` from `Ɤ` order by id;
select value from `ɤ`;
-- @separator:table
select mo_ctl('dn','flush','sql_unicode15.Ɤ');
select mo_table_col_min('sql_unicode15','Ɤ','ɤ'), mo_table_col_max('sql_unicode15','Ɤ','ɤ');

-- A predicate on a different column must not prune the matching partition.
create table partition_keys (`Ɤ` int primary key, `ɤ` int)
partition by range (`Ɤ`) (partition p0 values less than (1), partition p1 values less than maxvalue);
insert into partition_keys values (0,1), (1,0);
select count(*) as matching from partition_keys where `ɤ` = 1;
select count(*) as matching from partition_keys where `Ɤ` = 1;

-- Changing a generated unique key reads the previous row from this transaction.
create table workspace_keys (
  id int primary key, `Ɤ` varchar(16), `ɤ` int not null unique, hits int not null,
  marker int generated always as (100 + hits) stored unique
);
begin;
insert into workspace_keys (id,`Ɤ`,`ɤ`,hits) values (1,'keep',22,0);
insert into workspace_keys (id,`Ɤ`,`ɤ`,hits) values (2,'input',22,0) on duplicate key update hits = hits + 1;
commit;
select id, `Ɤ`, `ɤ`, hits, marker from workspace_keys order by id;

create table generated_keys (
  id int primary key,
  s varchar(32),
  mapped varchar(64) generated always as (hex(lower(s))) stored unique,
  e enum('Ɤ','ɤ'),
  flags set('Ɤ','ɤ')
);
insert into generated_keys (id,s,e,flags) values (1,'Ɤ','Ɤ','Ɤ'),(2,'ɤ','ɤ','ɤ');
select id,mapped,e+0,flags+0 from generated_keys order by id;
insert into generated_keys (id,s) values (3,'Ɤ');
update generated_keys set s='Ɤ' where id=2;
select id from generated_keys where mapped=hex(lower('ɤ'));
update generated_keys set s='ɤX' where id=2;
select id,mapped from generated_keys where id=2;
select s,p,s ilike p as matches from generated_keys cross join (select 'Ɤ%' as p union all select 'ɤ%' as p) as probes order by id,hex(p);

-- JSON_QUOTE keeps the released write behavior for stored expressions.
create table quote_rows (id int primary key, src varchar(20), j json generated always as (json_quote(src)) stored);
insert into quote_rows (id,src) values (1,'😀'),(2,'Ɤ');
insert into quote_rows (id,src) values (3,'𐗀');
select id, json_unquote(j) as quoted from quote_rows order by id;

set experimental_fulltext2_index=1;
create table docs (id bigint primary key, body text, `Ɤ` int, `ɤ` int);
insert into docs values (1,'needle prefixꟋsuffix',11,99),(2,'other prefixɤsuffix',12,100);
create fulltext2 index body_idx on docs (body) include (`Ɤ`,`ɤ`);
select `ɤ` from docs where match(body) against('needle');
select `ɤ`,`Ɤ` from docs where match(body) against('needle') limit 1;
select id from docs where match(body) against('prefixɤsuffix');
create table match_cols (id bigint primary key, `Ɤ` text, `ɤ` text);
insert into match_cols values (1,'leftvalue','needle'),(2,'needle','rightvalue');
create fulltext2 index left_idx on match_cols (`Ɤ`);
create fulltext2 index right_idx on match_cols (`ɤ`);
select id from match_cols where match(`ɤ`) against('needle');
select id from match_cols where match(`Ɤ`) against('needle');

-- Feature codes use uppercase keys, while scopes use lowercase keys.
begin;
select mo_feature_registry_upsert('u33559_ɤ', 'Unicode key', '{"allowed_scope":["Ɤ"]}', true);
select mo_feature_registry_upsert('u33559_Ɤ', 'Unicode key', '{"allowed_scope":["Ɤ","ɤ"]}', true);
select mo_feature_limit_upsert(0, 'u33559_ɤ', 'ɤ', 1);
select mo_feature_limit_upsert(0, 'u33559_ɤ', 'Ɤ', 11);
select mo_feature_limit_upsert(0, 'u33559_Ɤ', 'Ɤ', 21);
select mo_feature_limit_upsert(0, 'u33559_Ɤ', 'ɤ', 22);
select hex(feature_code) as feature_key, hex(scope) as scope_key, quota from mo_catalog.mo_feature_limit
where account_id=0 and feature_code in ('U33559_ɤ','U33559_Ɤ') order by feature_key,scope_key;
rollback;
select count(*) as remaining from mo_catalog.mo_feature_registry where feature_code in ('U33559_ɤ','U33559_Ɤ');

drop database sql_unicode15;
