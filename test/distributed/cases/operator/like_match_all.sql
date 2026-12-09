-- @suit
-- @case
-- @desc: Constant all-percent LIKE patterns use the match-all path
-- @label:bvt
select count(*) as n from generate_series(1,8192) g where (cast(g.result as char) collate utf8mb4_general_ci) like '%%';
select count(*) as n from generate_series(1,8192) g where (cast(g.result as char) collate utf8mb4_general_ci) like '%';
select count(*) as n from generate_series(1,16384) g where (cast(g.result as char) collate utf8mb4_general_ci) like '%%';
select count(*) as n from generate_series(1,16384) g where (cast(g.result as char) collate utf8mb4_general_ci) like '%';

drop table if exists like_match_all_33800;
create table like_match_all_33800 (id int, s varchar(32) collate utf8mb4_general_ci);
insert into like_match_all_33800 values (1, ''), (2, 'é中'), (3, '%'), (4, '%%'), (5, null);
select id, s like '%' as one_pct, s like '%%' as two_pct, s like '%%%' as three_pct, s like '' as empty_pat, s ilike '%%' as ilike_pct, s not like '%%' as not_like_pct, s like null as null_pat from like_match_all_33800 order by id;
select id, s like '%%' escape '%' as escaped_pct, s like '%%%' escape '%' as escaped_pair, s like '%%' escape '!' as other_escape, s like '%%\\%' as literal_suffix from like_match_all_33800 order by id;
drop table like_match_all_33800;
