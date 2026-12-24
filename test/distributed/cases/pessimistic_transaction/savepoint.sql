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
-- An unsupported undo must not become durable after a client catches the error.
begin;
insert into sp_insert_test values (3);
savepoint before_delete;
delete from sp_insert_test where id=1;
rollback to savepoint before_delete;
commit;
select id from sp_insert_test order by id;
drop table sp_insert_test;
