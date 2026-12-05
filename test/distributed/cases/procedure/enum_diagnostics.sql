-- Procedure DDL uses the mode saved with the routine and reports only the
-- final executed statement's conditions to its caller.
drop database if exists enum_proc_diag;
create database enum_proc_diag;
use enum_proc_diag;

set sql_mode = 'STRICT_TRANS_TABLES';
create procedure p_strict() 'begin create table strict_t (e enum(''x'',''x'')); end';
set sql_mode = '';
call p_strict();
show warnings;
select count(*) from information_schema.tables where table_schema='enum_proc_diag' and table_name='strict_t';

create procedure p_note() 'begin create table note_t (e enum(''x'',''x'')); end';
set sql_mode = 'STRICT_TRANS_TABLES';
call p_note();
show warnings;
select @@sql_mode;

set sql_mode = '';
create procedure p_last() 'begin create table first_t (e enum(''a'',''a'')); create table last_t (e enum(''x'',''x'')); end';
call p_last();
show warnings;
create procedure p_clear() 'begin create table clear_t (e enum(''x'',''x'')); if 0=1 then set @unused=1; end if; end';
call p_clear();
show warnings;

set sql_mode = 'STRICT_TRANS_TABLES';
create procedure p_star(out code int) language 'starlark'
$$
rs, err = mo.sql("create table star_t(e enum('x','x'))")
out_code = mo.errno()
$$;
set sql_mode = '';
set @code = 0;
call p_star(@code);
select @code;
select count(*) from information_schema.tables where table_schema='enum_proc_diag' and table_name='star_t';

set sql_mode = 'STRICT_TRANS_TABLES';
drop database enum_proc_diag;
