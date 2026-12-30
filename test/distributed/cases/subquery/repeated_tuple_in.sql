-- #36430. A failed tuple comparison cannot make x and y equal for the next one.
drop database if exists repeated_tuple_in;
create database repeated_tuple_in;
use repeated_tuple_in;
create table l (x int, y int);
create table r (k int);
insert into l values (1, 2);
insert into r values (1);
select (x,y) in (select k,k from r), (x,y) in (select k,k from r) from l;

-- A NULL comparison can leave the result unknown or be outweighed by a mismatch.
insert into l values (1, 1), (1, null), (null, 2);
select x, y, (x,y) in (select k,k from r) as hit,
       (x,y) not in (select k,k from r) as miss
from l order by x, y;
select x, y, x = 1 and y = 1 as hit, not (x = 1 and y = 1) as miss
from l order by x, y;

-- The only candidate is (NULL,NULL,2,2). The last pair can decide the result
-- even when all three preceding comparisons are unknown.
select x, y, (x,y,y,x) in (select x,x,y,y from l where x is null) as hit,
       (x,y,y,x) not in (select x,x,y,y from l where x is null) as miss
from l order by x, y;

-- An anti join also keeps nonmatching rows.
select x, y, (x,y) in (select k,k from r) as hit
from l where not exists (select k from r where x = k and y = k)
order by x, y;
drop database repeated_tuple_in;
