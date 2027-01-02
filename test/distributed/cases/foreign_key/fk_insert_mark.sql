-- @suite
drop database if exists fk_insert_mark;
create database fk_insert_mark;
use fk_insert_mark;

-- Two parent witnesses must not multiply a child. NULLs satisfy MATCH SIMPLE.
create table p(k int, seq int, primary key(k,seq));
insert into p select result,1 from generate_series(1,8192) g;
insert into p select result,2 from generate_series(1,8192) g;
create table c(id int primary key, ref int, foreign key(ref) references p(k));
begin;
insert into c select k,if(k<=6144,null,k) from p where seq=1;
select count(*) as n,count(ref) as matched,sum(ref<>id) as wrong_key from c;
rollback;
select count(*) as n from c;

-- A NULL in the build cannot satisfy a non-NULL orphan. Reject the entire batch.
create table u(id int primary key,k int unique);
insert into u select k,if(k=1,null,k) from p where seq=1;
create table cu(id int primary key,ref int,foreign key(ref) references u(k));
insert into cu select id,if(id=1,null,id) from u;
select count(*) as n,count(ref) as matched,sum(ref<>id) as wrong_key from cu;
insert into cu select id+8192,if(id=8192,1,if(id=1,null,id)) from u;
select count(*) as n,max(id) as last_id from cu;

-- IGNORE drops only the orphan, including when lookup returns UNKNOWN.
insert ignore into cu select id+8192,if(id=8192,1,if(id=1,null,id)) from u;
show warnings;
select count(*) as n,count(ref) as matched,max(id) as last_id from cu;

-- Empty and multi-key relations keep their own NULL semantics.
create table e(id int primary key);
create table ce(id int primary key,ref int,foreign key(ref) references e(id));
insert into ce values(1,null);
insert into ce values(2,null),(3,1);
select count(*) as n,count(ref) as matched from ce;
create table cc(id int primary key,a int,b int,foreign key(a,b) references p(k,seq));
insert into cc values(1,null,3),(2,99999,null),(3,1,2),(4,null,null);
insert into cc values(5,1,1),(6,2,3),(7,99999,null);
select count(*) as n,count(a) as na,count(b) as nb from cc;

-- Two missing parents on one row produce one warning. NULL exempts only its own FK.
create table cm(id int primary key,a int,b int,foreign key(a) references e(id),foreign key(b) references u(k));
insert ignore into cm values(1,1,1),(2,null,2),(3,null,1);
show warnings;
select id from cm order by id;

drop database fk_insert_mark;
