-- @case
-- @desc: CALL publishes NEXTVAL to the owning session exactly once per body statement.
-- @label:bvt

drop database if exists issue35479;
create database issue35479;
use issue35479;
create sequence s as bigint start with 1 no cycle;
create sequence other_s as bigint start with 1 no cycle;
create sequence previous_s as bigint start with 1 no cycle;
create sequence direct_s as bigint start with 1 no cycle;
create procedure p_next() 'begin select nextval(''s''); end';
create procedure p_previous() 'begin select currval(''previous_s''); select lastval(); end';
create procedure p_multi() 'begin select nextval(''s''); select nextval(''s''); select nextval(''other_s''); select currval(''s''); select currval(''other_s''); select lastval(); end';

-- Direct controls and values inherited from earlier statements in the same session.
select nextval('previous_s') as n;
select nextval('direct_s') as n;
select currval('direct_s') as n;
call p_previous();
select currval('previous_s') as curr_previous, lastval() as last_val;

-- Repeated CALL returns and publishes each allocated value once.
call p_next();
select currval('s') as curr_s, lastval() as last_val;
select last_seq_num,is_called from s;
call p_next();
select currval('s') as curr_s, lastval() as last_val;
select last_seq_num,is_called from s;

-- Multiple result sets, repeated statements and independent sequence IDs.
call p_multi();
select currval('s') as curr_s, currval('other_s') as curr_other, lastval() as last_val;
select last_seq_num,is_called from s;
select last_seq_num,is_called from other_s;
select nextval('s') as n;
select currval('s') as curr_s, lastval() as last_val;

-- A separate connection has independent session values but shares persistence.
-- @session:id=1
use issue35479;
select currval('s');
select lastval();
select nextval('s') as n;
select currval('s') as curr_s, lastval() as last_val;
-- @session
select currval('s') as curr_s, lastval() as last_val;
select nextval('s') as n;
select currval('s') as curr_s, lastval() as last_val;

-- Exhaustion reports an error without erasing the last successful publication.
create sequence bounded_s as bigint minvalue 0 start with 1 maxvalue 1 no cycle;
create procedure p_bounded() 'begin select nextval(''bounded_s''); end';
call p_bounded();
select currval('bounded_s') as curr_s, lastval() as last_val;
call p_bounded();
select currval('bounded_s') as curr_s, lastval() as last_val;
select last_seq_num,is_called from bounded_s;

-- Direct procedure expressions refresh before reads and publish only on success.
create sequence set_s as bigint start with 1 no cycle;
create procedure p_select_then_set() 'begin declare last_seen bigint; declare current_seen bigint; select nextval(''set_s''); set last_seen = lastval(); set current_seen = currval(''set_s''); set @captured = last_seen; set @curr_captured = current_seen; end';
create procedure p_set_then_select() 'begin declare before_seen bigint; declare after_seen bigint; set before_seen = lastval(); select nextval(''set_s''); set after_seen = lastval(); set @before_select = before_seen; set @after_select = after_seen; set @after_curr = currval(''set_s''); end';
create sequence error_set_s as bigint minvalue 0 start with 1 maxvalue 2 no cycle;
create procedure p_error_direct() 'begin set @direct_error = 0 + nextval(''error_set_s'') + nextval(''error_set_s''); end';
create sequence nested_set_s as bigint start with 1 no cycle;
create procedure p_inner_set() 'begin declare captured bigint; select nextval(''nested_set_s''); set captured = lastval(); set @inner_captured = captured; end';
create procedure p_outer_set() 'begin call p_inner_set(); set @outer_last = lastval(); end';
select nextval('set_s') as n;
call p_select_then_set();
select @captured as captured, @curr_captured as curr_captured, currval('set_s') as curr_s, lastval() as last_val, last_seq_num, is_called from set_s;
call p_set_then_select();
select @before_select as before_select, @after_select as after_select, @after_curr as after_curr, currval('set_s') as curr_s, lastval() as last_val, last_seq_num, is_called from set_s;
select nextval('error_set_s') as n;
call p_error_direct();
select currval('error_set_s') as curr_s, lastval() as last_val, last_seq_num, is_called from error_set_s;
call p_outer_set();
select @inner_captured as inner_captured, @outer_last as outer_last, currval('nested_set_s') as curr_s, lastval() as last_val, last_seq_num, is_called from nested_set_s;
start transaction;
call p_set_then_select();
rollback;
select @before_select as before_select, @after_select as after_select, @after_curr as after_curr, currval('set_s') as curr_s, lastval() as last_val, last_seq_num, is_called from set_s;

drop database issue35479;
