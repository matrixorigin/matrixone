-- @case
-- @desc: Standalone EXPLAIN VALUES covers plain, analyzed, verbose and JSON plans.
-- @label:bvt

-- Executing the bare statement returns the value rows themselves.
values row(1,'a'),row(2,'b');
-- Plain EXPLAIN prints the VALUES plan without executing it.
explain values row(1,'a'),row(2,'b');
-- ANALYZE reports the two rows and leaves the comparison to VERBOSE.
-- @regex("inputRows=2 outputRows=2\b", true)
-- @regex("Cardinality\[", false)
explain analyze values row(1,'a'),row(2,'b');
-- VERBOSE compares estimates and measured output for the scan and projection.
-- @regex("Project", true)
-- @regex("Values Scan", true)
-- @regex("inputRows=2 outputRows=2", true)
-- @regex("Cardinality\[0\] estimatedRows=2 actualRows=2\b", true)
-- @regex("Cardinality\[1\] estimatedRows=2 actualRows=2\b", true)
explain analyze verbose values row(1,'a'),row(2,'b');
-- JSON form serializes the same plan for machine consumers.
explain format=json values row(1,'a'),row(2,'b');
