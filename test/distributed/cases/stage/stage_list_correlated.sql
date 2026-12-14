-- #34454: APPLY must use the current path, including NULL between directories.
drop stage if exists correlated_stage_list;
create stage correlated_stage_list url='file://$resources';
select n.result, substring_index(f.file, '/', -1) as file_name
from generate_series(1, 5) n cross apply stage_list(
case n.result
when 1 then 'stage://correlated_stage_list/load_data/jsonline_array.jl*'
when 3 then 'stage://correlated_stage_list/json_table/input.json*'
when 4 then 'stage://correlated_stage_list/load_data/jsonline_array.jl*'
else CAST(NULL AS VARCHAR) end) f
order by n.result, file_name;
-- Constant inputs use their single stored value even at later outer rows.
select n.result, count(*) as files from generate_series(1, 2) n
cross apply stage_list('stage://correlated_stage_list/json_table/input.json*') f
group by n.result order by n.result;
select count(*) as files from stage_list(NULL) f;
drop stage correlated_stage_list;
-- Check teardown before a later run can clean up leftover state.
select count(*) as remaining_stages from mo_catalog.mo_stages where stage_name = 'correlated_stage_list';
