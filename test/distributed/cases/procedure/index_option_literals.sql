-- Procedure DDL must reparse decoded index options as string literals.
drop database if exists procedure_index_literals;
create database procedure_index_literals;
use procedure_index_literals;
set @saved_hnsw = @@experimental_hnsw_index;
set @saved_ivf = @@experimental_ivf_index;
set experimental_hnsw_index = 1;
set experimental_ivf_index = 1;
create table vectors(id bigint primary key, v vecf32(4));
insert into vectors values (1, '[1,0,0,0]'), (2, '[0,1,0,0]');
set @tid = (select rel_id from mo_catalog.mo_tables where reldatabase = 'procedure_index_literals' and relname = 'vectors');

-- #36376: the same quantization must survive direct, prepared and procedure DDL.
create index ix using hnsw on vectors(v) quantization 'int8';
select distinct algo, algo_params from mo_catalog.mo_indexes where table_id = @tid and name = 'ix';
drop index ix on vectors;
prepare s from 'create index ix using hnsw on vectors(v) quantization ''int8''';
execute s;
deallocate prepare s;
select distinct algo, algo_params from mo_catalog.mo_indexes where table_id = @tid and name = 'ix';
drop index ix on vectors;
create procedure p_quant() 'begin create index ix using hnsw on vectors(v) quantization ''int8''; end';
call p_quant();
call p_quant();
select distinct algo, algo_params from mo_catalog.mo_indexes where table_id = @tid and name = 'ix';
drop index ix on vectors;

-- #36375: a nonempty comment alone must work, including on a regular inline KEY.
create procedure p_comment() 'begin create index ix using hnsw on vectors(v) comment ''small model''; end';
call p_comment();
call p_comment();
select distinct algo, `comment` from mo_catalog.mo_indexes where table_id = @tid and name = 'ix';
drop index ix on vectors;
create procedure p_inline() 'begin create table docs(id bigint primary key, n int, key idx(n) comment ''model''''s index''); end';
call p_inline();
select distinct `comment` from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = 'procedure_index_literals' and relname = 'docs') and name = 'idx';

-- Both options also share the ALTER TABLE ADD INDEX path.
create procedure p_ivf() 'begin alter table vectors add index ix using ivfflat(v) lists=1 quantization ''int8'' comment ''向量索引''; end';
call p_ivf();
select distinct algo, algo_params, `comment` from mo_catalog.mo_indexes where table_id = @tid and name = 'ix';
drop index ix on vectors;

-- Invalid values must reach semantic validation and leave no index behind.
create procedure p_bad() 'begin create index ix using hnsw on vectors(v) quantization ''int4''; end';
call p_bad();
select count(*) as remaining_indexes from mo_catalog.mo_indexes where table_id = @tid and name = 'ix';
set experimental_hnsw_index = @saved_hnsw;
set experimental_ivf_index = @saved_ivf;
drop database procedure_index_literals;
