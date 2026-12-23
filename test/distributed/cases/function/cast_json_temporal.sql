-- @bvt:parallel
select cast(json_extract('{"d":"2024-02-29"}', '$.d') as date) as d, cast(cast('"12:34:56"' as json) as time) as tm;
select cast(cast('"2026-01-31 01:02:03"' as json) as datetime) as dt, cast(cast('"2026-01-31 01:02:03"' as json) as timestamp) as ts;
select cast(cast('null' as json) as date) as d, cast(json_extract('{}', '$.missing') as time) as tm;
select cast(cast('20240131' as json) as date);
select cast(cast('[]' as json) as timestamp);
