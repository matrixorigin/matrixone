drop database if exists fk_issue_33113;
create database fk_issue_33113;
use fk_issue_33113;

-- #33113: a parent DELETE can reach one grandchild both through an
-- ON DELETE CASCADE path and through an ON DELETE SET NULL that then
-- triggers ON UPDATE CASCADE. The cascade-deleted row must not survive
-- as the updated replacement.
create table p (id int primary key, code varchar(10) unique);
create table c1 (id int primary key, pid int, foreign key (pid) references p(id) on delete cascade);
create table c2 (id int primary key, x varchar(10) unique, foreign key (x) references p(code) on delete set null);
create table g (id int primary key, c1id int, x varchar(10), key ix_c1id (c1id), key ix_x (x), foreign key (c1id) references c1(id) on delete cascade, foreign key (x) references c2(x) on update cascade);
insert into p values (1, 'P1'), (2, 'P2');
insert into c1 values (10, 1), (20, 2);
insert into c2 values (100, 'P1'), (200, 'P2');
insert into g values (1, 20, 'P1'), (2, 10, 'P2'), (3, 10, 'P1'), (4, 20, 'P2');
set @ix_name = (select index_table_name from mo_catalog.mo_indexes where name = 'ix_c1id' and table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'g') limit 1);
set @ix_query = concat('select __mo_index_pri_col as id from `', @ix_name, '` order by id');
prepare ix_rows from @ix_query;
execute ix_rows;
delete from p where id = 1;
select id, c1id, x from g order by id;
execute ix_rows;
deallocate prepare ix_rows;
select id from g force index (ix_c1id) where c1id = 20 order by id;
select id, pid from c1 order by id;
select id, x from c2 order by id;
select id, code from p order by id;

create table expected_g (id int primary key, x varchar(10), key ix_x (x));
insert into expected_g values (1, NULL), (4, 'P2');
set @actual_x = (select index_table_name from mo_catalog.mo_indexes where name = 'ix_x' and table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'g') limit 1);
set @expected_x = (select index_table_name from mo_catalog.mo_indexes where name = 'ix_x' and table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'expected_g') limit 1);
set @compare_x = concat('select id, k, sum(delta) as balance from (select __mo_index_pri_col as id, hex(__mo_index_idx_col) as k, 1 as delta from `', @actual_x, '` union all select __mo_index_pri_col, hex(__mo_index_idx_col), -1 from `', @expected_x, '`) entries group by id, k having sum(delta) <> 0 order by id, k');
prepare compare_x from @compare_x;
execute compare_x;
deallocate prepare compare_x;
select id from g force index (ix_x) where x = 'P1' order by id;
select id from g force index (ix_x) where x = 'P2' order by id;
drop database fk_issue_33113;
