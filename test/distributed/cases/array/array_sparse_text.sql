-- The sparse text form of a vector (#20566): "{i:v,...}/N" lists the non-zero
-- elements by 0-based index, then the dimension, and reads as the dense vector.
drop database if exists array_sparse_text;
create database array_sparse_text;
use array_sparse_text;

-- the issue's examples
select '{0:1.5,2:3.5}/5'::vecf32(5);
select cast('{0:1.5,2:3.5}/5' as vecf32(5));
select '{0:1.5,2:3.5}/5'::vecf32(4);
select '[0,1.5,0,3.5,0]'::vecf32(5) = '{1:1.5,3:3.5}/5'::vecf32(5);

-- any order, spaces, the zero vector, and every element type
select '{ 3 : 2 , 0 : 1 }/4'::vecf64(4);
select '{}/3'::vecf32(3);
select '{1:2.5}/3'::vecbf16(3), '{1:2.5}/3'::vecf16(3);
select '{0:-128,2:127}/3'::vecint8(3), '{1:255}/2'::vecuint8(2);
select '{0:1.5,2:3.5}/3'::vecf8(3) = '[1.5,0,3.5]'::vecf8(3);
select '{0:1.5,2:3.5}/3'::vecf4(3) = '[1.5,0,3.5]'::vecf4(3);

-- the elements are checked as in the "[...]" form
select '{0:1.5}/2'::vecint8(2);
select '{0:300}/2'::vecuint8(2);
select '{0:NaN}/2'::vecf32(2);

-- malformed input
select '{0:1}'::vecf32(1);
select '{0:1}/0'::vecf32(1);
select '{2:1}/2'::vecf32(2);
select '{1:1,1:2}/2'::vecf32(2);
select '{-1:1}/2'::vecf32(2);
select '{0:1}/65536'::vecf32(3);

-- stored values and functions see the dense vector
create table t (id int primary key, v vecf32(4), w vecint8(4));
insert into t values (1, '{0:1.5,2:3.5}/4', '{3:-2}/4'), (2, '[1,2,3,4]', '[0,0,0,0]');
insert into t values (3, '{1:1}/5', '{}/4');
select * from t order by id;
select id, l2_distance(v, '{2:3.5}/4') d, inner_product(v, '{0:2}/4') ip from t order by id;
update t set v = '{3:9}/4' where id = 2;
select v from t where id = 2;
select id from t where v = '{0:1.5,2:3.5}/4';
prepare s from 'select ?::vecf32(4)';
set @p = '{1:7}/4';
execute s using @p;
deallocate prepare s;

-- LOAD reads it too, and checks the dimension
create table lt (id int, v vecf32(4));
load data infile '$resources/load_data/vec_sparse_text.csv' into table lt fields terminated by ',' enclosed by '"' ignore 1 lines;
select * from lt order by id;
create table lt_bad (id int, v vecf32(4));
load data infile '$resources/load_data/vec_sparse_text_bad.csv' into table lt_bad fields terminated by ',' enclosed by '"' ignore 1 lines;
select count(*) from lt_bad;

drop database array_sparse_text;
