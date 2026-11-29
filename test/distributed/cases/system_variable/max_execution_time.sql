-- The session timer interrupts a read-only SELECT and leaves the connection usable.
set @saved_max_execution_time = @@session.max_execution_time;
set session max_execution_time = 500;
select sleep(3) as slept;
-- FOR share here is a substring length, so this SELECT is still timed.
select sleep(3) from (select 2 as share) t where length(substring('abc' from 1 for share)) = 2;
select 1 as reusable;

-- Zero disables the timer for a SELECT that exceeds the former limit.
set session max_execution_time = 0;
select sleep(0.75) as slept;
set session max_execution_time = @saved_max_execution_time;
