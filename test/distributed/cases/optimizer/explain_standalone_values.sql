-- @case
-- @desc: Standalone EXPLAIN VALUES covers the public consumers: the plain plan, executing ANALYZE VERBOSE, and the JSON plan.
-- @label:bvt

-- Executing the bare statement returns the value rows themselves.
values row(1,'a'),row(2,'b');
-- Plain EXPLAIN prints the VALUES plan without executing it.
explain values row(1,'a'),row(2,'b');
-- Executing ANALYZE VERBOSE runs the VALUES and reports the real per-node row counts.
-- @regex("Project", true)
-- @regex("Values Scan", true)
-- @regex("inputRows=2 outputRows=2", true)
explain analyze verbose values row(1,'a'),row(2,'b');
-- JSON form serializes the same plan for machine consumers.
explain format=json values row(1,'a'),row(2,'b');
