--- @metacmp(false)

drop table if exists t1;
create table t1(a int);
insert into t1 values(1),(2),(3),(4);
select count(*) from t1;

begin;
select count(*) from t1;
truncate t1;
select count(*) from t1;
show columns from t1;
create table t2(a int,b int);
-- TRUNCATE commits the preceding transaction and starts a fresh one. The
-- table creation and following insert therefore remain after ROLLBACK.
-- @sortkey:0
show tables;
insert into t2 values (1,2),(2,3);
rollback;
-- @sortkey:0
show tables;
select count(*) from t1;

begin;
truncate t1;
select count(*) from t1;
show columns from t1;
-- t2 was committed by the previous TRUNCATE boundary; this insert runs in
-- the new transaction and remains after its ROLLBACK as well.
-- @sortkey:0
show tables;
insert into t2 values (1,2),(2,3);
rollback;
-- @sortkey:0
show tables;
select count(*) from t1;

begin;
truncate t1;
select count(*) from t1;
show columns from t1;
-- A second truncate in the same session must not resurrect the old workspace.
-- @sortkey:0
show tables;
insert into t2 values (1,2),(2,3);
truncate t1;
truncate t1;
commit;
-- @sortkey:0
show tables;
select count(*) from t1;
select count(*) from t2;

-- Native reloads must preserve both the old data and the transaction boundary.
set @saved_sql_mode = @@sql_mode;
set sql_mode = 'MATRIXONE_NATIVE';
insert into t1 values (7);
prepare tr from 'truncate table t1';
begin;
insert into t2 values (7,7);
execute tr;
insert into t1 values (8);
-- A different connection must not see the write preceding the prepared TRUNCATE.
-- @session:id=2&user=sys:dump&password=111
select count(*) from truncate_table_3.t2 where a = 7;
-- @session
rollback;
select a from t1;
select count(*) from t2;
deallocate prepare tr;
begin;
insert into t2 values (8,8);
truncate table missing_target;
rollback;
select count(*) from t2;
set sql_mode = @saved_sql_mode;
