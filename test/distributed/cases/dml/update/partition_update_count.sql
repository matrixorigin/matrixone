-- @suit
-- @case
-- @desc: Keep p1 empty until the last UPDATE to exercise the S3 path (#35687).
-- @label:bvt

drop table if exists t_part_update_count;
create table t_part_update_count (id int primary key, k int)
partition by range (id) (
  partition p0 values less than (10),
  partition p1 values less than (20)
);
insert into t_part_update_count values (5, 1), (6, 1);
update t_part_update_count set k = 2;
select row_count() as changed_rows;
select id, k from t_part_update_count order by id;
update t_part_update_count set id = 15 where id = 5;
select row_count() as changed_rows;
select id, k from t_part_update_count order by id;
drop table t_part_update_count;
