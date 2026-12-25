-- A strict single-table UPDATE applies rows in ORDER BY order, or else in
-- primary-key order. A row may not claim a key still owned by a later row.
-- Issue #33534.
drop database if exists update_key_order;
create database update_key_order;
use update_key_order;

create table t(id int primary key, v int);
insert into t values (1,100),(2,200);
update t set id=id+1, v=v+1 order by id;
select * from t order by id;
update t set id=id+1, v=v+1;
select * from t order by id;
update t set id=3-id, v=v+1;
select * from t order by id;
update t set id=3-id, v=v+1 limit 2;
select * from t order by id;
update t set id=id+1, v=v+1 order by id limit 2;
select * from t order by id;
update t set id=id+1, v=v+1 order by id limit 1;
select * from t order by id;
update t set id=id+1, v=v+1 order by id desc;
select * from t order by id;
update t set id=id+1, v=v+1 order by id desc limit 2;
select * from t order by id;
update t set id=id+10, v=v+1 order by id;
select * from t order by id;
update t set id=id, v=v+1;
select * from t order by id;
update t set v=v+1 order by id;
select * from t order by id;

-- A key released by an earlier row can be reused.
create table r(id int primary key, v int);
insert into r values (5,500),(1,100),(2,200);
update r set id=id+3 order by id desc;
select * from r order by id;

-- LIMIT still selects by old primary key when numbering is skipped.
update r set id=id+10 limit 0;
select * from r order by id;
update r set id=id+10 limit 1;
select * from r order by id;
update r set id=id+1 order by id desc limit 1;
select * from r order by id;

create table u(id int primary key, u int unique, v int);
insert into u values (1,10,0),(2,20,0);
update u set u=case id when 1 then 20 else 30 end;
select * from u order by id;
update u set u=30-u;
select * from u order by id;
update u set u=case id when 1 then 20 else 30 end order by id desc;
select * from u order by id;
insert into u values (3,10,0);
insert into u values (4,20,0);

-- Positions 3 and 4 stay unchanged after an ascending shift fails.
create table p(id int primary key, pos int not null, name varchar(10), unique key uk_pos(pos));
insert into p values (1,1,'a'),(2,2,'b'),(3,3,'c'),(4,4,'d');
update p set pos=pos+1 where pos>=3 order by pos;
select * from p order by id;
update p set pos=pos+1 where pos>=3;
select * from p order by id;
update p set pos=pos+1 where pos>=3 order by pos limit 2;
select * from p order by id;
prepare s1 from 'update p set pos=pos+? where pos>=? order by pos';
set @a=1, @b=3;
execute s1 using @a, @b;
select * from p order by id;
deallocate prepare s1;
update p set pos=pos+1 where pos>=3 order by pos desc;
select * from p order by id;

-- The failed statement keeps earlier work of the transaction.
create table q(id int primary key, pos int not null, unique key uk_pos(pos));
insert into q values (1,1),(2,2),(3,3),(4,4);
begin;
insert into q values (5,5);
update q set pos=pos+1 where pos>=3 order by pos;
select * from q order by id;
update q set pos=pos+1 where pos>=3 order by pos desc;
commit;
select * from q order by id;

create table cp(a int, b int, v int, primary key(a,b));
insert into cp values (1,1,0),(2,1,0);
update cp set a=a+1 order by a;
select * from cp order by a, b;
update cp set a=a+1 order by a desc;
select * from cp order by a, b;

create table cu(id int primary key, a int, b int, unique key uk_ab(a,b));
insert into cu values (1,1,1),(2,2,1);
update cu set a=a+1 order by id;
select * from cu order by id;
update cu set a=a+1 order by id desc;
select * from cu order by id;

-- Multi-table UPDATE keeps its existing behavior.
create table s(id int primary key, w int);
insert into s values (3,7),(4,8);
update t, s set t.v=s.w where t.id-10=s.id;
select * from t order by id;

-- LIMIT without ORDER BY takes the first rows in primary-key order.
create table lm(id int primary key, v int);
insert into lm values (11,0),(12,0),(13,0),(14,0);
update lm set id=id+1 where id>=13;
update lm set id=id+10 order by id desc;
update lm set id=id-1 limit 2;
select * from lm order by id;

-- Stored generated unique keys, tables without a primary key and
-- ON UPDATE CASCADE follow the same order.
create table g(id int primary key, k int, kk int as (k*2) stored, unique key(kk));
insert into g(id,k) values (1,1),(2,2),(3,3);
update g set k=k+1;
update g set k=k+1 order by id desc;
select * from g order by id;
create table nopk(a int, b int, unique key(a), key(b));
insert into nopk values (1,1),(2,2),(3,3);
update nopk set a=a+1;
update nopk set a=a+1 order by a desc;
select * from nopk order by a;
create table par(id int primary key);
create table chi(id int primary key, pid int, foreign key(pid) references par(id) on update cascade);
insert into par values (1),(2),(3);
insert into chi values (10,1),(20,2),(30,3);
update par set id=id+1;
update par set id=id+1 order by id desc;
select * from par order by id;
select * from chi order by id;

drop database update_key_order;
