-- In ON DUPLICATE KEY UPDATE an ENUM or SET column is read as its label if the
-- whole assignment has one of a few forms. In all others it is its number.
drop database if exists on_duplicate_key_enum_set;
create database on_duplicate_key_enum_set;
use on_duplicate_key_enum_set;
create table t (id int primary key, e enum('red','green','7'), s set('a','b','7'), v varchar(40), n int);
insert into t values (1,'green','a,b','old',5);

-- the column alone: the stored row, VALUES() and the row alias
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = e, n = length(e);
select v, n from t;
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = values(s), n = length(values(s));
select v, n from t;
insert into t(id,e,s) values (1,'red','a') as new on duplicate key update v = new.e, n = length(t.s);
select v, n from t;

-- CAST AS CHAR
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = cast(e as char);
select v from t;
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = cast(values(s) as char);
select v from t;
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = convert(values(e), char);
select v from t;

-- labels that are numbers
insert into t(id,e,s) values (1,'7','7') on duplicate key update v = values(e), n = length(values(s));
select v, n from t;

-- NULL and the empty SET
update t set e = null, s = '', v = 'old', n = 5;
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = e, n = length(s);
select v, n from t;
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = s, n = length(e);
select concat('[', v, ']'), n from t;
update t set e = 'green', s = 'a,b', v = 'old', n = 5;

-- other targets, and a label that is too long
create table sh (id int primary key, e enum('red','blue'), c varchar(3), ch char(6), b varbinary(10), tx text, tn tinyint);
insert into sh values (1,'blue','x','x','x','x',0);
insert into sh(id,e) values (1,'red') on duplicate key update c = values(e), ch = e, b = e, tx = cast(e as char), tn = length(e);
select * from sh;
insert into sh(id,e) values (1,'red') on duplicate key update c = e;
select c from sh;
insert ignore into sh(id,e) values (1,'red') on duplicate key update c = e;
select c from sh;

-- several rows with the same key, and INSERT ... SELECT
insert into t(id,e,s,v) values (2,'red','a',''),(2,'green','b','x'),(2,'7','7','y') on duplicate key update v = e, e = values(e);
select e, v from t where id = 2;
create table src (id int, e enum('red','green','7'), s set('a','b','7'));
insert into src values (2,'green','a,b'),(3,'red','b');
insert into t(id,e,s) select id, e, s from src on duplicate key update v = values(e), n = length(values(s)), s = values(s);
select id, e, s, v, n from t where id > 1 order by id;

-- prepared statements and INSERT IGNORE
prepare p from 'insert into t(id,e,s) values (?,?,?) on duplicate key update v = values(e), n = n + ?';
set @id = 3, @e = 'green', @s = 'a', @n = 100;
execute p using @id, @e, @s, @n;
execute p using @id, @e, @s, @n;
deallocate prepare p;
select e, v, n from t where id = 3;
insert ignore into t(id,e,s) values (3,'7','7') on duplicate key update v = values(s), n = length(values(e));
select v, n from t where id = 3;

-- a binary column without space for a label
create table vb (id int primary key, e enum('red','blue'), b0 varbinary(0), b4 varbinary(4));
insert into vb values (1,'blue','','');
insert into vb(id,e) values (1,'red') on duplicate key update b0 = e;
insert into vb(id,e) values (1,'red') on duplicate key update b4 = e;
select length(b0), b4 from vb;

-- a prepared statement executed again, also after the labels have changed, and two ENUM columns
create table al (id int primary key, e enum('red','green'), f enum('x','y','z'), u varchar(20), v varchar(20), w varchar(20));
insert into al values (1,'green','z','old','old','old'), (2,'red','x','old','old','old');
prepare p from 'insert into al(id,e,f) values (?,2,2) on duplicate key update u = values(e), v = cast(e as char), w = values(f)';
set @id = 1;
execute p using @id;
set @id = 2;
execute p using @id;
select id, u, v, w from al order by id;
update al set u = 'old', v = 'old', w = 'old';
alter table al modify e enum('red','brown','green');
set @id = 1;
execute p using @id;
set @id = 2;
execute p using @id;
select id, u, v, w from al order by id;
deallocate prepare p;

-- several assignments with a subquery, and ENUM and SET columns that INSERT leaves out
create table so (id int primary key, e enum('red','green') default 'green', s set('a','b') default 'a,b', v varchar(20), w varchar(20), n int);
insert into so values (1,'red','a','old','old',0);
insert into so(id) values (1) on duplicate key update v = values(e), n = (select max(id) + 6 from src), w = values(s);
select * from so;
insert into so(id) select id - 1 from src where id = 2 on duplicate key update v = e, w = cast(values(s) as char), n = (select count(*) from src where src.id > so.id);
select * from so;

-- a later assignment reads the new value of an earlier one
insert into t(id,e,s) values (3,'green','b') on duplicate key update e = values(e), v = e, n = e + 0;
select e, s, v, n from t where id = 3;

-- also the label that was stored in a text column
insert into t(id,e,s) values (3,'red','b') on duplicate key update v = e, n = v;
insert into t(id,e,s) values (3,'red','b') on duplicate key update v = e, e = if(v = 'green', values(e), e);
select e, v, n from t where id = 3;

-- a row alias that gives a column the name of another one
insert into t(id,e,s,n) values (1,'red','a',7) as r(e,x,y,z) on duplicate key update n = length(values(e)), v = r.x;
select v, n from t where id = 1;

-- a generated column, a CHECK and indexes
create table g (id int primary key, e enum('red','green'), k int, v varchar(20), up varchar(20) as (concat(e,'+')) stored, constraint c1 check (e <> 'green' or v <> 'bad'), unique key (k), key (v), key (e));
insert into g(id,e,k,v) values (1,'red',1,'a'),(2,'green',2,'b');
insert into g(id,e,k,v) values (3,'green',1,'c') on duplicate key update v = e, e = values(e);
select id, e, k, v, up from g order by id;
insert into g(id,e,k,v) values (2,'red',9,'bad') on duplicate key update v = values(v);
select id from g where v = 'red';
select id from g where e = 'green' order by id;
select id from g where up = 'green+' order by id;

-- an ENUM primary key
create table pk (e enum('red','green') primary key, v varchar(20));
insert into pk values ('green','a');
insert into pk values ('green','b') on duplicate key update e = values(e), v = e;
select * from pk;

-- labels with another collation
create table co (id int primary key, u enum('red','green') collate utf8mb4_unicode_ci, b enum('red','green') collate utf8mb4_bin, v varchar(20), w varchar(20) collate utf8mb4_unicode_ci, n int, k int);
insert into co values (1,'green','green','keep','keep',0,0);
insert into co(id,u,b) values (1,'red','red') on duplicate key update v = u, w = values(b), n = length(u), k = length(values(b));
select v, w, n, k from co;
insert into co(id,u,b) values (1,'red','red') on duplicate key update v = cast(values(u) as char), w = cast(b as char);
select v, w from co;

-- the label of a SET column always has the default collation
create table sc (id int primary key, s set('a','b') collate utf8mb4_unicode_ci, v varchar(20));
insert into sc values (1,'a,b','old');
insert into sc(id,s) values (1,'a') on duplicate key update v = cast(s as char);
select v from sc;

-- everything else reads the number, as before: here it is what the statement asks for
update t set e = 'green', s = 'b', v = 'old', n = 5 where id = 1;
insert into t(id,e,s) values (1,'red','a') on duplicate key update n = e, v = e + s;
select v, n from t where id = 1;
insert into t(id,e,s) values (1,'red','a') on duplicate key update n = e + 0 + values(e) * 10 + s * 100, v = if(e = 2, 'two', 'other');
select v, n from t where id = 1;
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = if(values(e) = '2', 'two', 'other');
select v from t where id = 1;
-- not supported: a comparison with a label
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = if(e = 'green', 'yes', 'no');
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = if(e = 'green', s, cast('none' as char));
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = if(e = 'green', s, 0);
insert into t(id,e,s) values (1,'red','a') on duplicate key update e = if(e = 'green', e, values(e));
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = if(e = 'GREEN', 'yes', 'no');
select v from t where id = 1;
insert into t(id,e,s) values (1,'red','a') on duplicate key update e = values(e), s = values(s);
select e, s from t where id = 1;
drop database on_duplicate_key_enum_set;
