-- In ON DUPLICATE KEY UPDATE an ENUM or SET column is its label when it is
-- assigned to a text column, given to a text function, or compared with string
-- literals. Everywhere else it is its number.
drop database if exists on_duplicate_key_enum_set;
create database on_duplicate_key_enum_set;
use on_duplicate_key_enum_set;
create table t (id int primary key, e enum('red','green','7'), s set('a','b','7'), v varchar(40), n int);
insert into t values (1,'green','a,b','old',5);

-- assigned to a text column: the stored row, VALUES() and the row alias
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = e, n = length(e);
select v, n from t;
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = values(s);
select v from t;
insert into t(id,e,s) values (1,'red','a') as new on duplicate key update v = new.e;
select v from t;
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = if(n = 5, e, 'other');
select v from t;
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = case when n = 1 then 'one' when n = 5 then s end;
select v from t;

-- text functions
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = concat(e,'-',values(e),'-',s,'-',values(s));
select v from t;
insert into t(id,e,s) values (1,'red','a') as new on duplicate key update v = concat(upper(new.e),'!',t.e,'!',new.s);
select v from t;
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = concat_ws('/', left(e,2), replace(e,'g','G'), trim(both 'g' from e), substring(s,3)), n = find_in_set('b',s) * 10 + char_length(e);
select v, n from t;

-- a short text column, also as the other result of IFNULL
create table sh (id int primary key, e enum('red','blue'), s set('a','b'), c varchar(4), v varchar(20));
insert into sh values (1,'blue','a,b','x','old');
insert into sh(id,e,s) values (1,'red','a') on duplicate key update c = e, v = ifnull(s, c);
select c, v from sh;
insert into sh(id,e,s) values (1,'red','a') on duplicate key update c = values(s), v = concat(if(id = 1, e, c), '!');
select c, v from sh;
-- too long for the column
insert into sh(id,e,s) values (1,'red','a') on duplicate key update c = concat(e, '!');
select c from sh;

-- compared with string literals, as in SELECT
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = if(e = 'green', 'yes', 'no'), n = values(e) <> 'red';
select v, n from t;
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = concat(e = 'GREEN', 'green' = e, e = 'green ', e = '', e = 'blue', e in ('red','green'), e in ('red','blue'));
select v from t;
select concat(e = 'GREEN', 'green' = e, e = 'green ', e = '', e = 'blue', e in ('red','green'), e in ('red','blue')) as v from t;
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = concat(s = 'a,b', s = 'b,a', s = 'a', s = '', s in ('a','a,b'));
select v from t;
select concat(s = 'a,b', s = 'b,a', s = 'a', s = '', s in ('a','a,b')) as v from t;
insert into t(id,e,s) values (1,'7','7') on duplicate key update v = concat(values(e) = '7', values(e) = '3', values(e) = 3, values(s) = '7', values(s) = '4', values(s) = 4);
select v from t;
insert into t(id,e,s) values (1,'red','b') on duplicate key update e = if(e = 'green', e, values(e)), s = if(s in ('a','b'), s, values(s));
select e, s from t;

-- numbers
insert into t(id,e,s) values (1,'red','a') on duplicate key update n = e, v = e + s;
select v, n from t;
insert into t(id,e,s) values (1,'red','a') on duplicate key update n = e + 0 + values(e) * 10 + s * 100, v = if(e in (1,2), 'in', 'out');
select v, n from t;
insert into t(id,e,s) values (1,'red','a') on duplicate key update n = ifnull(e,0) + s, v = concat(e + s, e, mod(e,s), e between 1 and s, e = 2);
select v, n from t;
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = date_add('2020-01-01', interval e day), n = bit_count(ifnull(s,0));
select v, n from t;
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = case ifnull(s,0) when 2 then 'ok' when '4' then 'x' else 'no' end, n = nullif(3, ifnull(s,0));
select v, n from t;

insert into t(id,e,s) values (1,'red','a') on duplicate key update v = case s when '4' then 'four' when 2 then 'two' else 'no' end, n = nullif(s,'1');
select v, n from t;

-- a row alias that gives a column the name of another one
insert into t(id,e,s,n) values (1,'red','a',7) as r(e,x,y,z) on duplicate key update n = values(e), v = concat(r.e, r.x);
select v, n from t;

-- ENUM and SET targets, NULL and the empty SET
insert into t(id,e,s) values (1,'red','a') on duplicate key update e = values(e), s = values(s), v = concat(e, s);
select e, s, v from t;
insert into t(id,e,s) values (1,null,'') on duplicate key update e = values(e), s = values(s), v = concat('[',values(s),']'), n = values(s) + 0;
select e, s, v, n from t;
insert into t(id,e,s) values (1,'red','a') on duplicate key update v = coalesce(e, 'none'), n = e = 'red', e = if(e = 'red', e, values(e));
select e, v, n from t;

-- several rows with the same key, and INSERT ... SELECT
insert into t(id,e,s,v) values (2,'red','a',''),(2,'green','b','x'),(2,'7','7','y') on duplicate key update v = concat(v, e, values(e), ';'), e = values(e);
select e, v from t where id = 2;
create table src (id int, e enum('red','green','7'), s set('a','b','7'));
insert into src values (2,'green','a,b'),(3,'red','b');
insert into t(id,e,s) select id, e, s from src on duplicate key update v = concat(e,'<-',values(e)), n = values(s) + 0, s = values(s);
select id, e, s, v, n from t where id > 1 order by id;

-- prepared statements and INSERT IGNORE
prepare p from 'insert into t(id,e,s) values (?,?,?) on duplicate key update v = concat(e, ?, values(e)), n = e + ?';
set @id = 3, @e = 'green', @s = 'a', @t = '->', @n = 100;
execute p using @id, @e, @s, @t, @n;
execute p using @id, @e, @s, @t, @n;
deallocate prepare p;
select e, v, n from t where id = 3;
insert ignore into t(id,e,s) values (3,'7','7') on duplicate key update v = concat(e, '/', values(s)), n = length(values(e));
select v, n from t where id = 3;

-- a later assignment reads the new value of an earlier one
insert into t(id,e,s) values (3,'green','b') on duplicate key update e = values(e), v = concat(e,'/',s), n = e + 0;
select e, s, v, n from t where id = 3;

-- a generated column, a CHECK and indexes
create table g (id int primary key, e enum('red','green'), k int, v varchar(20), up varchar(20) as (concat(e,'+')) stored, constraint c1 check (e <> 'green' or v <> 'bad'), unique key (k), key (v), key (e));
insert into g(id,e,k,v) values (1,'red',1,'a'),(2,'green',2,'b');
insert into g(id,e,k,v) values (3,'green',1,'c') on duplicate key update v = concat(e, '=', values(e), '=', up), e = values(e);
select id, e, k, v, up from g order by id;
insert into g(id,e,k,v) values (2,'red',9,'bad') on duplicate key update v = if(e = 'green', values(v), 'x');
select id from g where v = 'red=green=red+';
select id from g where e = 'green' order by id;
select id from g where up = 'green+' order by id;

-- other collations: a column alone is its label, and in all other expressions
-- ENUM columns are numbers, which cannot conflict with other text
create table co (id int primary key, e enum('red','green'), u enum('red','green') collate utf8mb4_unicode_ci, b enum('red','green') collate utf8mb4_bin, v varchar(60), w varchar(60) collate utf8mb4_unicode_ci, n int);
insert into co values (1,'green','green','green','keep','keep',5);
insert into co(id,u) values (1,'red') on duplicate key update v = if(n = 5, schema(), concat(u, '!')), w = if(n = 5, concat(database()), u);
select v, w from co;
insert into co(id,u) values (1,'red') on duplicate key update v = if(n = 5, version() is not null, u), w = if(left(u, 1) = current_user(), 'y', 'n');
select v, w from co;
insert into co(id,u) values (1,'red') on duplicate key update v = concat(user(), u) = concat(user(), 2), w = find_in_set(u, database());
select v, w from co;
update co set v = 'keep', w = 'keep';
insert into co(id,e,u) values (1,'red','red') on duplicate key update v = ifnull(v, u), w = ifnull(w, e);
select v, w from co;
insert into co(id,e,u) values (1,'red','red') on duplicate key update v = if(n = 5, v, u), w = if(n = 5, w, e);
select v, w from co;
insert into co(id,e,u,b) values (1,'red','red','red') on duplicate key update v = u, w = values(b);
select v, w from co;
insert into co(id,e,u) values (1,'red','red') on duplicate key update v = concat(e, '-', database()), w = concat(u, n);
select v, w from co;

-- an ENUM primary key
create table pk (e enum('red','green') primary key, v varchar(20));
insert into pk values ('green','a');
insert into pk values ('green','b') on duplicate key update e = values(e), v = concat(e, v, values(v));
select * from pk;
drop database on_duplicate_key_enum_set;
