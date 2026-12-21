set @@autocommit = 1;


begin;
-- no error
savepoint a;
-- no error
release savepoint a;
-- no error
savepoint b;
rollback to savepoint b;
-- no error
release savepoint b;
commit;
create table sp_insert_test(id int primary key);
begin;
insert into sp_insert_test values (1);
savepoint before_second;
insert into sp_insert_test values (2);
rollback to savepoint before_second;
release savepoint before_second;
commit;
select id from sp_insert_test order by id;
drop table sp_insert_test;
