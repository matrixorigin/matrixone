-- @suite
-- @case
-- @desc: exact DECIMAL negative zero is normalized only for FLOAT/DOUBLE targets
-- @label:bvt

drop database if exists issue_31914_decimal_negative_zero;
create database issue_31914_decimal_negative_zero;
use issue_31914_decimal_negative_zero;

create table decimal_negative_zero (id int primary key, f float, d double);
insert into decimal_negative_zero values
    (1, -0.0, -0.0),
    (2, (-0.00), (-0.00)),
    (3, -(0.0), -(0.0)),
    (4, -1.5, -1.5),
    (5, 0.0, 0.0),
    (6, -0e0, -0e0);
select id, concat(f) as float_text, concat(d) as double_text from decimal_negative_zero order by id;

update decimal_negative_zero set f = -0.0, d = -(0.0) where id = 4;
prepare issue_31914_insert from 'insert into decimal_negative_zero values (7, -0.0, -0.0)';
execute issue_31914_insert;
deallocate prepare issue_31914_insert;
select id, concat(f) as float_text, concat(d) as double_text from decimal_negative_zero where id in (4, 7) order by id;

select concat(cast(-0.0 as double)) as decimal_cast_text, concat(cast(-0e0 as double)) as ieee_cast_text;

drop database issue_31914_decimal_negative_zero;
