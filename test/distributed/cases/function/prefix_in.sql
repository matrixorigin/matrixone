drop database if exists prefix_in_regression;
create database prefix_in_regression;
use prefix_in_regression;

-- A matching prefix wins over NULL; a nonmatch with NULL is UNKNOWN.
select prefix_in('abc', (NULL, 'a')) as matched,
       prefix_in('abc', ('z', NULL)) as unknown_result,
       not prefix_in('abc', ('z', NULL)) as negated_unknown;

create table t(id int primary key, k varchar(64), p varchar(64));
insert into t values (1, 'abc', 'a'), (2, 'abc', NULL), (3, 'az', 'z');
select id, prefix_in(k, (p, 'z')) as result from t order by id;

-- A prepared value can be rebound to NULL without changing list storage.
prepare prefix_stmt from 'select id, prefix_in(k, (?, ''z'')) as result from t order by id';
set @prefix_value = 'a';
execute prefix_stmt using @prefix_value;
set @prefix_value = NULL;
execute prefix_stmt using @prefix_value;
deallocate prepare prefix_stmt;

drop database prefix_in_regression;
