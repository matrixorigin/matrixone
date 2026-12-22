drop database if exists func_string_findinset_length;
create database func_string_findinset_length;
use func_string_findinset_length;
create table t (id int primary key, g varchar(20) collate utf8mb4_general_ci, u varchar(20) collate utf8mb4_unicode_ci, b varchar(20) collate utf8mb4_bin, l varchar(20) collate utf8mb4_general_ci);
insert into t values
(1, 'é', 'é', 'é', 'e'),
(2, 'é', 'é', 'é', 'e,x'),
(3, 'é', 'é', 'é', 'x,e'),
(4, 'é', 'é', 'é', 'è'),
(5, 'e', 'e', 'e', 'é'),
(6, 'É', 'É', 'É', 'é'),
(7, 'éé', 'éé', 'éé', 'ee'),
(8, null, null, null, 'e');
-- a list with fewer bytes than the string has no match
select id, find_in_set(g, l) as g from t order by id;
select id, find_in_set(g, 'e') as g, find_in_set(u, 'e') as u, find_in_set(b, 'e') as b from t order by id;
select id, find_in_set(g, 'e,x') as g, find_in_set(u, 'e,x') as u, find_in_set(b, 'e,x') as b from t order by id;
select id from t where find_in_set(g, l) > 0 order by id;
drop database func_string_findinset_length;
