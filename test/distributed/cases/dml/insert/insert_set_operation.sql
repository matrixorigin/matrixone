drop table if exists insert_set_op;
create table insert_set_op (i bigint);
insert into insert_set_op select 1 union all select 1 union all select 2;
select i from insert_set_op order by i;
insert into insert_set_op select 3 as i union select 4 order by i desc limit 1;
select i from insert_set_op order by i;
insert into insert_set_op select 5 union all select 6, 7;
select count(*) as remaining_rows from insert_set_op;
drop table insert_set_op;
