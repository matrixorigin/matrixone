drop database if exists paired_exists;
create database paired_exists;
use paired_exists;
create table f(k bigint, l int, v int, x int, y int, primary key(k,l));
select a.k,a.v from f a where a.x>a.y and exists (select 1 from f b where b.k=a.k and b.v<>a.v) and not exists (select 1 from f b where b.k=a.k and b.v<>a.v and b.x>b.y) order by a.k,a.v;
insert into f values (1,0,7,2,1),(1,1,7,3,1),(1,2,null,2,1),(1,3,-1,null,1),(2,0,1,2,1),(2,1,null,1,0),(3,0,7,3,1),(3,1,-1,3,1),(4,0,9,2,1),(4,1,8,0,null),(5,0,1,1,0);
select a.k,a.v from f a where a.x>a.y and exists (select 1 from f b where b.k=a.k and b.v<>a.v) and not exists (select 1 from f b where b.k=a.k and b.v<>a.v and b.x>b.y) order by a.k,a.v;
create table d(k bigint);
insert into d values (1),(1),(2),(4);
select d.k,m.v from d left join (select a.k,a.v from f a where a.x>a.y and exists (select 1 from f b where b.k=a.k and b.v<>a.v) and not exists (select 1 from f b where b.k=a.k and b.v<>a.v and b.x>b.y)) m on d.k=m.k order by d.k,m.v;
prepare paired from 'select a.k,a.v from f a where a.x>a.y and exists (select 1 from f b where b.k=a.k and b.v<>a.v) and not exists (select 1 from f b where b.k=a.k and b.v<>a.v and b.x>b.y) order by a.k,a.v';
execute paired;
begin;
insert into f values (1,4,8,2,1);
execute paired;
delete from f where k=4 and l=1;
select a.k,a.v from f a where a.x>a.y and exists (select 1 from f b where b.k=a.k and b.v<>a.v) and not exists (select 1 from f b where b.k=a.k and b.v<>a.v and b.x>b.y) order by a.k,a.v;
rollback;
execute paired;
deallocate prepare paired;

-- Each input key must be stored exactly once, even with duplicate matches in d.
create table targets (b int, id bigint);
set session optimizer_hints = 'execType=2';
insert into targets select 1, a.k from f a where a.l=0 and exists (select 1 from d where d.k=a.k);
insert into targets select 2, a.k from f a where a.l=0 and not exists (select 1 from d where d.k=a.k);
set session optimizer_hints = default;
select b, id from targets order by b, id;
drop database paired_exists;
