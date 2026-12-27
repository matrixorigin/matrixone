-- issue 36205: a filter that compares two columns, on blocks where one of them
-- holds a single value
drop database if exists filter_constant_block_column;
create database filter_constant_block_column;
use filter_constant_block_column;

create table t (k bigint not null, a date not null, b date not null, c varchar(10) not null);
insert into t select result, date '1994-03-10', date_add(date '1994-02-01', interval result % 30 day), 'x' from generate_series(1, 20000) g;
-- @ignore:0
select mo_ctl('dn', 'flush', 'filter_constant_block_column.t');

-- no row passes
select sum(k) from t where a < b;
select count(*) from t where a < b;
select k, a, b, c from t where a < b order by k;
-- some rows pass
select count(*), sum(k), min(b), max(b) from t where a > b and b < date '1994-02-11';
-- all rows pass
select count(*), sum(k) from t where a > b;

drop database filter_constant_block_column;
