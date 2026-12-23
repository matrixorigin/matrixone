drop database if exists fk_decimal_packed_width;
create database fk_decimal_packed_width;
use fk_decimal_packed_width;
set foreign_key_checks = 1;

create table p(x int, y decimal(10,2), primary key(x,y));
insert into p values(1,1.00);
create table c(id int primary key, a int, b decimal(10,3), constraint fk foreign key(a,b) references p(x,y));
insert into c values(1,1,1.000);
insert into c values(2,1,2.000);
create table same_scale(id int primary key, a int, b decimal(10,2), foreign key(a,b) references p(x,y));
insert into same_scale values(1,1,1.00);
insert into same_scale values(2,1,2.00);
-- @session:id=1{
use fk_decimal_packed_width;
select id,a,cast(b as char) as b_text from c order by id;
select id,a,cast(b as char) as b_text from same_scale order by id;
select cast(1.00 as decimal(10,2)) = cast(1.000 as decimal(10,3)) as decimal_values_equal;
-- @session}

-- Nullable composite rows are exempt. Failed writes leave the old row intact.
insert into c values(3,null,1.000),(4,1,null);
insert into c values(5,null,1.000),(6,1,1.000);
insert ignore into c values(7,1,1.000),(8,null,1.000);
update c set a=1 where id=3;
insert into c values(9,1,1.000) on duplicate key update b=values(b);
insert into c values(4,1,1.000) on duplicate key update b=values(b);
replace into c values(4,1,1.000);
select id,a,cast(b as char) as b_text from c order by id;

-- Both endpoint directions and a change in precision alone can change the packed length.
create table p_reverse(y decimal(10,3) primary key);
insert into p_reverse values(-1.000),(0.000);
create table c_reverse(id int primary key, y decimal(10,2), foreign key(y) references p_reverse(y));
insert into c_reverse values(1,-1.00);
insert into c_reverse values(2,0.00);
select id from c_reverse order by id;
create table precision_only(id int primary key, a int, b decimal(7,2), foreign key(a,b) references p(x,y));
insert into precision_only values(1,1,1.00);
select id from precision_only order by id;

-- Different declarations may have the same packed length.
create table same_length(id int primary key, a int, b decimal(9,1), foreign key(a,b) references p(x,y));
insert into same_length values(1,1,1.0);
insert into same_length values(2,1,2.0);
select id,a,cast(b as char) as b_text from same_length order by id;

-- Declared widths matter for wider DECIMAL representations too.
create table wide_parent(x int, y decimal(20,2), primary key(x,y));
insert into wide_parent values(1,1.00);
create table wide_child(id int primary key, a int, b decimal(20,3), foreign key(a,b) references wide_parent(x,y));
insert into wide_child values(1,1,1.000);
select id from wide_child order by id;
create table widest_parent(x int, y decimal(51,2), primary key(x,y));
insert into widest_parent values(1,1.00);
create table widest_child(id int primary key, a int, b decimal(51,3), foreign key(a,b) references widest_parent(x,y));
insert into widest_child values(1,1,1.000);
select id from widest_child order by id;

-- A known-impossible DECIMAL match must skip comparison casts after the NULL exemption.
create table odku_parent(a int, b decimal(65,30), primary key(a,b));
create table odku_child(id int primary key, a int, b decimal(65,0), foreign key(a,b) references odku_parent(a,b));
insert into odku_parent values(1,1);
insert ignore into odku_child values(1,1,1234567890123456789012345678901234567890123456789),(2,null,1234567890123456789012345678901234567890123456789) on duplicate key update b=values(b);
insert ignore into odku_child values(2,1,1234567890123456789012345678901234567890123456789),(3,1,null) on duplicate key update a=values(a);
select id,a,cast(b as char) as b_text from odku_child order by id;

-- ALTER validates existing rows. A failed ALTER leaves its original table intact.
create table existing_child(id int primary key, a int, b decimal(10,3));
insert into existing_child values(1,1,1.000);
alter table existing_child add foreign key(a,b) references p(x,y);
select id,a,cast(b as char) as b_text from existing_child order by id;

-- Previously accepted mixed-width rows cannot match a parent action.
create table action_parent(x int, y decimal(10,2), primary key(x,y));
create table actions_child(id int primary key, a int, b decimal(10,3), foreign key(a,b) references action_parent(x,y) on update cascade on delete cascade);
create table actions_control(id int primary key, a int, b decimal(10,2), foreign key(a,b) references action_parent(x,y) on update cascade on delete set null);
insert into action_parent values(1,1.00),(2,2.00);
set foreign_key_checks = 0;
insert into actions_child values(1,1,1.000),(2,2,2.000);
set foreign_key_checks = 1;
insert into actions_control values(1,1,1.00),(2,2,2.00);
update action_parent set y=3.00 where x=1;
delete from action_parent where x=2;
-- @session:id=2{
use fk_decimal_packed_width;
select x,cast(y as char) as y_text from action_parent order by x;
select id,a,cast(b as char) as b_text from actions_child order by id;
select id,a,cast(b as char) as b_text from actions_control order by id;
-- @session}

drop database fk_decimal_packed_width;
