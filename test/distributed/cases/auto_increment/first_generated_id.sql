-- The first generated ID can follow an explicit row and survives a later manual insert.
drop table if exists ai_first_id;
create table ai_first_id(id bigint auto_increment primary key, v int) auto_increment = 100;
insert into ai_first_id values (50, 1), (null, 2), (null, 3);
select last_insert_id();
select id, v from ai_first_id order by v;
insert into ai_first_id values (60, 4);
select last_insert_id();
drop table ai_first_id;

-- 8193 rows cross a batch boundary in INSERT SELECT.
drop table if exists ai_first_batch;
create table ai_first_batch(id bigint auto_increment primary key, v bigint);
insert into ai_first_batch(v) select result from generate_series(1,8193) g;
select last_insert_id();
select min(id), max(id), count(*) from ai_first_batch;
drop table ai_first_batch;
