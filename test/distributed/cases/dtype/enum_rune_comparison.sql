-- RuneX is a physical representation of short CHAR/VARCHAR; it must not
-- change ENUM text comparison or the selected SQL collation.
set @saved_map_short_char_type = @@session.map_short_char_type;
set session map_short_char_type = on;
drop database if exists enum_rune_comparison;
create database enum_rune_comparison;
use enum_rune_comparison;
create table t (
    id int primary key,
    e enum('a','b') collate utf8mb4_general_ci,
    s varchar(1) collate utf8mb4_general_ci,
    c char(1) collate utf8mb4_general_ci,
    b varchar(1) collate utf8mb4_bin
);
insert into t values (1,'a','A','A','A'),(2,'b','b','b','b'),(3,null,'A','A','A'),(4,'a',null,null,null),(5,null,null,null,null);
select id,e=s as eq_left,s=e as eq_right,e=c as eq_char,e<>s as ne,
       e<=>s as nullsafe,e in(s) as in_text,e not in(s) as not_in_text,
       e in(s,2) as in_mixed,s in(e,'z') as reverse_in,
       e=b as eq_binary,e<s as lt,e<=s as le
from t order by id;
select id from t where e=s order by id;
select l.id as enum_id,r.id as text_id from t l join t r on l.e=r.s order by l.id,r.id;
prepare enum_rune_stmt from 'select id from t where e=s and id=?';
set @enum_rune_id=1;
execute enum_rune_stmt using @enum_rune_id;
deallocate prepare enum_rune_stmt;
update t set e=s where id=1;
select id,e,e+0 from t where id=1;
create table t2 (id int primary key,e enum('a','b') collate utf8mb4_general_ci);
insert into t2 select id,s from t;
select id,e,e+0 from t2 order by id;

create table u (
    id int primary key,
    e enum('é','a') collate utf8mb4_unicode_ci,
    s varchar(1) collate utf8mb4_general_ci
);
insert into u values (1,'é','e'),(2,'a','A'),(3,null,'a');
-- @regex("Illegal mix of collations", true)
select id,e=s from u order by id;
select id,e=(s collate utf8mb4_unicode_ci) as explicit_unicode from u order by id;
select id,(e collate utf8mb4_general_ci)=s as explicit_general from u order by id;

drop database enum_rune_comparison;
set session map_short_char_type = @saved_map_short_char_type;
