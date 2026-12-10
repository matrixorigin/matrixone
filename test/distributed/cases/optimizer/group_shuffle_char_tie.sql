-- A group compares CHAR values without their trailing spaces, but a shuffle on
-- a CHAR key hashes the stored bytes. GROUP BY RTRIM(ch), ch ties the two keys'
-- NDVs; breaking that tie must not move the distribution to ch, or the two
-- spellings of one value could reach different owners and form two groups.
-- Every value below is stored twice, bare and with two trailing spaces, so
-- each group must hold exactly two rows.
drop database if exists group_shuffle_char_tie_bvt;
create database group_shuffle_char_tie_bvt;
use group_shuffle_char_tie_bvt;
create table t (id bigint primary key, ch char(12), v int);
insert into t select result, if(result % 2 = 0, concat('k', result div 2), concat('k', result div 2, '  ')), 1 from generate_series(0, 4999999) g;
-- Control: the number of distinct values, by a single-owner DISTINCT.
select count(distinct rtrim(ch)) as distinct_values from t;
select count(*) as group_count, sum(if(c = 2, 1, 0)) as pairs, sum(c) as total_rows from (
  select rtrim(ch) as r, ch, count(*) as c from t group by rtrim(ch), ch) g;
drop database group_shuffle_char_tie_bvt;
