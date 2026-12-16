-- #34755: eliminating an unused PK LEFT JOIN must preserve right-side effects.
drop database if exists issue34755;
create database issue34755;
use issue34755;
create table l (id int);
create table r (id int primary key);
insert into l values (1);
insert into r values (1);
create sequence s as bigint start with 1;

select cast(nextval('s') as signed) as n
from l left join (select id from r where nextval('s') = '1') rr on l.id = rr.id;
select last_seq_num, is_called from s;

select l.id
from l left join (select id from r where nextval('missing_s') = '1') rr on l.id = rr.id;
drop database issue34755;
