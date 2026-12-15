-- @case
-- @desc: procedure IF/ELSEIF/WHILE/REPEAT conditions use nonzero as true and SQL NULL as not true (issues #33483 and #33485)
-- @label:bvt
drop database if exists sp_cond_33483_33485;
create database sp_cond_33483_33485;
use sp_cond_33483_33485;

create table if_events(id int primary key, stage varchar(20), input_value int null);
create procedure p_if_condition(v int, base_id int) '
begin
  if v then
    insert into if_events values(base_id, ''then'', v);
  else
    insert into if_events values(base_id, ''else'', v);
  end if;
  insert into if_events values(base_id + 10, ''after'', v);
end';
call p_if_condition(2, 1);
call p_if_condition(-1, 2);
call p_if_condition(1, 3);
call p_if_condition(0, 4);
call p_if_condition(null, 5);
select id, stage, input_value from if_events order by id;

create table numeric_if_events(id int primary key, stage varchar(20));
create procedure p_if_float_condition(v float, base_id int) '
begin
  if v then
    insert into numeric_if_events values(base_id, ''then'');
  else
    insert into numeric_if_events values(base_id, ''else'');
  end if;
  insert into numeric_if_events values(base_id + 10, ''after'');
end';
call p_if_float_condition(cast(0.25 as float), 1);
call p_if_float_condition(cast(-0.25 as float), 2);
call p_if_float_condition(cast(0.0 as float), 3);
create procedure p_if_double_condition(v double, base_id int) '
begin
  if v then
    insert into numeric_if_events values(base_id, ''then'');
  else
    insert into numeric_if_events values(base_id, ''else'');
  end if;
  insert into numeric_if_events values(base_id + 10, ''after'');
end';
call p_if_double_condition(cast(0.25 as double), 4);
call p_if_double_condition(cast(-0.25 as double), 5);
call p_if_double_condition(cast(0.0 as double), 6);
create procedure p_if_decimal_condition(v decimal(20, 10), base_id int) '
begin
  if v then
    insert into numeric_if_events values(base_id, ''then'');
  else
    insert into numeric_if_events values(base_id, ''else'');
  end if;
  insert into numeric_if_events values(base_id + 10, ''after'');
end';
call p_if_decimal_condition(cast(0.25 as decimal(20, 10)), 7);
call p_if_decimal_condition(cast(-0.25 as decimal(20, 10)), 8);
call p_if_decimal_condition(cast(0.00 as decimal(20, 10)), 9);
select id, stage from numeric_if_events order by id;
select cast(0.25 as float) as typed_float,
       cast(-0.25 as double) as typed_double,
       cast(0.25 as decimal(20, 10)) as typed_decimal;

create table elseif_events(id int primary key, stage varchar(20), input_value int null);
create procedure p_elseif_condition(v int, id int) '
begin
  if 0 then
    insert into elseif_events values(id, ''if'', v);
  elseif v then
    insert into elseif_events values(id, ''elseif'', v);
  else
    insert into elseif_events values(id, ''else'', v);
  end if;
end';
call p_elseif_condition(2, 1);
call p_elseif_condition(-1, 2);
call p_elseif_condition(0, 3);
call p_elseif_condition(null, 4);
select id, stage, input_value from elseif_events order by id;

create table while_events(id int primary key, stage varchar(20));
create procedure p_while_null() '
begin
  while null do
    insert into while_events values(1, ''loop'');
  end while;
  insert into while_events values(2, ''after_while'');
end';
call p_while_null();
create procedure p_while_nonzero(v int, loop_id int) '
begin
  while v do
    insert into while_events values(loop_id, ''loop'');
    set v = 0;
  end while;
  insert into while_events values(loop_id + 1, ''after_while'');
end';
call p_while_nonzero(2, 10);
call p_while_nonzero(-1, 20);
select id, stage from while_events order by id;

-- The i >= 4 guard is only a bounded witness for broken NULL handling.
-- Correct execution sees UNTIL NULL, then 0, then 1 and stops after three rows.
create table repeat_null_events(id int primary key, iteration int);
create procedure p_repeat_null_zero_one() '
begin
  declare i int default 0;
  declare done int default null;
  r: repeat
    set i = i + 1;
    insert into repeat_null_events values(i, i);
    if i = 2 then
      set done = 0;
    elseif i = 3 then
      set done = 1;
    end if;
    if i >= 4 then
      leave r;
    end if;
  until done end repeat r;
  insert into repeat_null_events values(10, i);
end';
call p_repeat_null_zero_one();
select id, iteration from repeat_null_events order by id;

-- The i >= 2 guard makes the original cond == 1 failure finite. With UNTIL 2
-- handled as true, exactly one row is committed and no guard is reached.
create table repeat_two_witness(id int primary key);
create procedure p_repeat_two() '
begin
  declare i int default 0;
  r: repeat
    set i = i + 1;
    insert into repeat_two_witness values(i);
    if i >= 2 then
      leave r;
    end if;
  until 2 end repeat r;
end';
call p_repeat_two();
select id from repeat_two_witness order by id;
select count(*) as repeat_two_rows from repeat_two_witness;

create table row_count_input(id int primary key);
create procedure p_row_count_after_condition() '
begin
  insert into row_count_input values(1);
  if 2 then
    select row_count() as rows_before_condition;
  else
    select -1 as rows_before_condition;
  end if;
end';
call p_row_count_after_condition();

create table error_choices(id int primary key);
insert into error_choices values(1), (2);
create table error_effects(id int primary key, stage varchar(20));
create procedure p_if_error() '
begin
  insert into error_effects values(1, ''before'');
  if (select id from error_choices) then
    insert into error_effects values(2, ''then'');
  else
    insert into error_effects values(3, ''else'');
  end if;
  insert into error_effects values(4, ''after'');
end';
call p_if_error();
select 1 as same_connection_after_error;
select count(*) as error_effect_rows from error_effects;

drop database if exists sp_cond_33483_33485;
