-- A replacement column remains a new value source across later ALTER clauses.
drop database if exists alter_copy_source_42;
create database alter_copy_source_42;
use alter_copy_source_42;
create table plain (id int primary key, v int);
insert into plain values (1,10),(2,20);
alter table plain drop column v, add column v int default 7;
select * from plain order by id;
create table u (id int primary key, v int, unique key uv(v));
insert into u values (1,10),(2,20);
alter table u drop column v, add column v int default 7 unique, modify column v int default 7;
show create table u;
select * from u force index(uv) order by id;
insert into u values (3,30);
select * from u ignore index(uv) order by id;
create table renamed (id int primary key, v int);
insert into renamed values (1,10),(2,20);
alter table renamed drop column v, add column v int default 7, change column v w int default 7;
select * from renamed order by id;
create table p (id int primary key, v int);
insert into p values (1,10),(2,20);
alter table p drop primary key, drop column id, add column id int default 8, add primary key(id);
show create table p;
select * from p order by id;
insert into p values (3,30);
select * from p order by id;

-- A reused name must not cause the old primary key to validate a different source.
create table chain_bad (id decimal(10,0) primary key, src decimal(10,0) not null, payload int, key ix(payload));
insert into chain_bad values (1,8,10),(2,8,20);
alter table chain_bad algorithm=copy, drop primary key, add primary key(src), drop column id, rename column src to mid, rename column mid to id;
show create table chain_bad;
select id,src,payload from chain_bad force index(ix) where payload in (10,20) order by id;
insert into chain_bad values (3,9,30);
select id,src,payload from chain_bad ignore index(ix) order by id;

create table chain_ok (id decimal(10,0) primary key, src decimal(10,0) not null, payload int);
insert into chain_ok values (1,8,10),(2,9,20);
alter table chain_ok algorithm=copy, drop primary key, add primary key(src), drop column id, rename column src to mid, rename column mid to id;
select id,payload from chain_ok order by id;

-- A second FK from the same child references a key whose decimal scale can change.
set @saved_mode=@@session.sql_mode;
set session sql_mode='';
create table fk_parent (id int primary key, amount decimal(10,2) unique);
create table fk_child (id int, amount decimal(10,2), constraint fk_id foreign key(id) references fk_parent(id), constraint fk_amount foreign key(amount) references fk_parent(amount));
insert into fk_parent values (1,-1.23);
insert into fk_child values (1,-1.23);
alter table fk_parent algorithm=copy, modify amount decimal(10,1);
select id,amount from fk_parent;
select count(*) as orphans from fk_child c left join fk_parent p on c.amount=p.amount where p.id is null;
alter table fk_child algorithm=copy, modify amount decimal(10,1);
alter table fk_parent algorithm=copy, add column payload int default 0;
insert into fk_parent(id,amount,payload) values(1,-1.23,8) on duplicate key update payload=values(payload);
select id,amount,payload from fk_parent;
set session sql_mode=@saved_mode;

-- A metadata-only width increase still checks the incoming FK, while its child may widen.
create table fk_text_parent (k varchar(8) primary key);
create table fk_text_child (k varchar(8), constraint fk_text foreign key(k) references fk_text_parent(k));
alter table fk_text_parent algorithm=inplace, modify k varchar(16);
alter table fk_text_child algorithm=inplace, modify k varchar(16);
select table_name,character_maximum_length from information_schema.columns where table_schema='alter_copy_source_42' and table_name in ('fk_text_parent','fk_text_child') and column_name='k' order by table_name;
drop database alter_copy_source_42;
