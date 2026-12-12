-- timestamp text is read in the server's time zone and shown in this
-- session's; use SYSTEM so it reads back as written. An earlier case file may
-- have left another zone set on this connection.
set @tvf_parse_jsonl_saved_tz = @@time_zone;
set time_zone = 'SYSTEM';

select * from parse_jsonl_data($$[1, 2, 3]
["foo", "bar", "zoo"]
{"foo": 1, "bar": "zoo"}
$$) t;

select * from parse_jsonl_data($$[1, 2, 3]
[4, 5, 6]
[1.1,2.2,3.3]
$$, 'iii'
) t;

select * from parse_jsonl_data($$[1, 2, 3]
[4, 5, 6]
[1.1,2.2,3.3]
$$, 'fIF'
) t;

select * from parse_jsonl_data($$[1, 2, 3]
[4, 5, 6]
[1.1,2.2, {"foo":2,"bar":"zoo"}]
$$, 'sss'
) t;

select * from parse_jsonl_data($$[1, 2, 3]
[4, 5, 6]
[1.1,2.2, {"foo":2,"bar":"zoo"}]
$$, '{"format":"array", "cols":[{"name":"x", "type":"int32"},{"name":"y","type":"float64"},{"name":"z","type":"string"}]}'
) t;

select * from parse_jsonl_data($${"x":1, "z":"zzz", "y":3.14}
{"x":2, "z":"zzz"}
{"x":3, "zzz":"z"}
{"y":2.7183, "zzz":666}
$$, '{"format":"object", "cols":[{"name":"x", "type":"int32"},{"name":"y","type":"float64"},{"name":"z","type":"string"}]}'
) t;

select * from parse_jsonl_data($$[true, 1, "2020-12-30 11:22:33"]
[false, 2, "2020-12-30 11:22:33"]
[null, 3, "2020-12-30 11:22:33"]
$$, 'bit'
) t;

select * from parse_jsonl_data($$[true, 1, "2020-12-30 11:22:33"]
[false, 2, "2020-12-30 11:22:33"]
[null, 3, "2020-12-30 11:22:33"]
$$, 'bIt'
) t;

-- error, invalid short format
select * from parse_jsonl_data($$[1, 2, 3]
[4, 5, 6]
[1.1,2.2, {"foo":2,"bar":"zoo"}]
$$, 'six'
) t;

-- error, invalid short format 
select * from parse_jsonl_data($$[1, 2, 3]
[4, 5, 6]
[1.1,2.2, {"foo":2,"bar":"zoo"}]
$$, '{"six'
) t;

-- error, invalid json
select * from parse_jsonl_data($$[true, 1, "2020-12-30 11:22:33"]
false, 2, "2020-12-30 11:22:33"
[null, 3, "2020-12-30 11:22:33"]
$$, 'bIt'
) t;

-- error, invalid timestamp
select * from parse_jsonl_data($$[1, 2, 3]
[true, 1, "foobar"]
$$, 'bIt'
) t;

-- error, too many columns
select * from parse_jsonl_data($$[true, 1, "2020-12-30 11:22:33", 42]
[false, 2, "2020-12-30 11:22:33"]
[null, 3, "2020-12-30 11:22:33"]
$$, 'bIt'
) t;

-- error, too few columns
select * from parse_jsonl_data($$[true, 1, "2020-12-30 11:22:33"]
[false, "2020-12-30 11:22:33"]
[null, 3, "2020-12-30 11:22:33"]
$$, 'bIt'
) t;

-- string outputs are newly authored utf8mb4_general_ci text, not legacy catalog data
select min(col0), max(col0) from parse_jsonl_data($$["a"]
["B"]
$$, 's') t;

select * from parse_jsonl_file('$resources/load_data/jsonline_array.jl') t;
select * from parse_jsonl_file('$resources/load_data/jsonline_array.jl.gz') t;
select * from parse_jsonl_file('$resources/load_data/jsonline_array.jl.bz2') t;
-- #34453: a NULL source is empty, including before the first valid APPLY row.
select count(*) from parse_jsonl_data(NULL, 'i') j;
select count(*) from parse_jsonl_file(CAST(NULL AS VARCHAR)) j;
select n.result, j.col0 from generate_series(1, 5) n
cross apply parse_jsonl_data(case when n.result % 2 = 1 then CAST(NULL AS VARCHAR) else '[7]' end, 'i') j
order by n.result;
select n.result, count(*) as source_rows from generate_series(1, 5) n
cross apply parse_jsonl_file(case when n.result % 2 = 1 then CAST(NULL AS VARCHAR) else '$resources/load_data/jsonline_array.jl' end) j
group by n.result order by n.result;

set time_zone = @tvf_parse_jsonl_saved_tz;
