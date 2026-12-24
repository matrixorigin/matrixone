-- Test: Generated Columns (GENERATED ALWAYS AS ... STORED)

-- ============================================================
-- 1. Basic CREATE TABLE with generated column
-- ============================================================
drop database if exists test_generated_col;
create database test_generated_col;
use test_generated_col;

create table t1 (a int, b int, c int generated always as (a + b) stored);
show create table t1;
desc t1;

-- ============================================================
-- 2. INSERT and computed values
-- ============================================================
insert into t1(a, b) values (1, 2);
insert into t1(a, b) values (10, 20), (100, 200);
select * from t1 order by a;

-- Implicit column list (generated column auto-excluded)
insert into t1 values (5, 6);
select * from t1 order by a;

-- NULL propagation
insert into t1(a, b) values (null, 3);
select * from t1 order by a;

-- ============================================================
-- 3. Error cases
-- ============================================================
-- Cannot insert into generated column explicitly
insert into t1(a, b, c) values (1, 2, 3);

-- Cannot update generated column directly
update t1 set c = 999 where a = 1;

-- ============================================================
-- 4. UPDATE recomputes generated column
-- ============================================================
update t1 set a = 50, b = 60 where a = 10;
select * from t1 order by a;

-- ============================================================
-- 5. Multiple generated columns
-- ============================================================
create table t2 (a int, b int, c int generated always as (a + b) stored, d int generated always as (a * b) stored);
insert into t2(a, b) values (3, 4);
select * from t2;

-- ============================================================
-- 6. Chained generated columns (d references c)
-- ============================================================
create table t3 (a int, b int, c int generated always as (a + b) stored, d int generated always as (c * 2) stored);
insert into t3(a, b) values (5, 10);
select * from t3;

-- ============================================================
-- 7. Shorthand AS (expr) STORED syntax
-- ============================================================
create table t4 (x int, y int, z int as (x - y) stored);
show create table t4;
insert into t4(x, y) values (100, 30);
select * from t4;

-- ============================================================
-- 8. String expression
-- ============================================================
create table t5 (first_name varchar(50), last_name varchar(50), full_name varchar(101) generated always as (concat(first_name, ' ', last_name)) stored);
insert into t5(first_name, last_name) values ('John', 'Doe'), ('Jane', 'Smith');
select * from t5 order by first_name;

-- ============================================================
-- 9. Table with primary key and generated column
-- ============================================================
create table t6 (id int primary key, val int, doubled int generated always as (val * 2) stored);
insert into t6(id, val) values (1, 10), (2, 20);
select * from t6 order by id;
update t6 set val = 15 where id = 1;
select * from t6 order by id;

-- ============================================================
-- 10. VIRTUAL generated columns
-- ============================================================
create table t7 (a int, b int, c int generated always as (a + b) virtual);
show create table t7;
insert into t7(a, b) values (1, 2);
insert into t7(a, b) values (10, 20), (100, 200);
select * from t7 order by a;

-- Implicit column list with VIRTUAL
insert into t7 values (5, 6);
select * from t7 order by a;

-- Cannot insert into VIRTUAL column
insert into t7(a, b, c) values (1, 2, 3);

-- Cannot update VIRTUAL column
update t7 set c = 999 where a = 1;

-- UPDATE recomputes VIRTUAL column
update t7 set a = 50, b = 60 where a = 10;
select * from t7 order by a;

-- ============================================================
-- 11. Default type is VIRTUAL (shorthand without keyword)
-- ============================================================
create table t8 (x int, y int, z int as (x * y));
show create table t8;
insert into t8(x, y) values (3, 7);
select * from t8;

-- ============================================================
-- 12. VIRTUAL with string expression
-- ============================================================
create table t9 (first_name varchar(50), last_name varchar(50), full_name varchar(101) generated always as (concat(first_name, ' ', last_name)) virtual);
insert into t9(first_name, last_name) values ('Alice', 'Bob');
select * from t9;

-- ============================================================
-- 13. Chained VIRTUAL columns
-- ============================================================
create table t10 (a int, b int, c int as (a + b) virtual, d int as (c * 2) virtual);
insert into t10(a, b) values (5, 10);
select * from t10;

-- ============================================================
-- 14. DESC / SHOW COLUMNS shows STORED GENERATED / VIRTUAL GENERATED
-- ============================================================
create table t11 (a int, b int, c int generated always as (a + b) stored, d varchar(100) as (concat(cast(a as varchar), '-', cast(b as varchar))) virtual);
desc t11;
show full columns from t11;

-- ============================================================
-- 15. INFORMATION_SCHEMA.COLUMNS shows GENERATION_EXPRESSION
-- ============================================================
select column_name, extra, generation_expression from information_schema.columns where table_schema = 'test_generated_col' and table_name = 't11' and column_name in ('a','b','c','d') order by ordinal_position;

-- ============================================================
-- 16. ALTER TABLE DROP COLUMN dependency check
-- ============================================================
create table t12 (a int, b int, d int, c int generated always as (a + b) stored);
-- @pattern
-- Cannot modify column 'a': generated column 'c' depends on it
alter table t12 drop column a;
-- dropping another referenced base column should also fail
alter table t12 drop column b;
-- dropping a non-referenced column should succeed
alter table t12 drop column d;
desc t12;

-- ============================================================
-- 17. ALTER TABLE ADD generated column
-- ============================================================
create table t13 (a int, b int);
insert into t13 values (1,2),(3,4);
alter table t13 add column c int generated always as (a + b) stored;
desc t13;
select * from t13 order by a;

-- ============================================================
-- 18. REPLACE INTO with generated column
-- ============================================================
create table t14 (id int primary key, a int, b int, c int generated always as (a * b) stored);
replace into t14 (id, a, b) values (1, 3, 4);
select * from t14;
replace into t14 (id, a, b) values (1, 5, 6);
select * from t14;

-- ============================================================
-- 19. CREATE TABLE LIKE preserves generated columns
-- ============================================================
create table t15 like t11;
show create table t15;
insert into t15 (a, b) values (10, 20);
select * from t15;

-- ============================================================
-- 20. Generated column with index
-- ============================================================
create table t16 (a int, b int, c int generated always as (a + b) stored, index idx_c (c));
insert into t16 (a, b) values (1,2),(3,4),(5,6);
select * from t16 where c = 7;

-- ============================================================
-- 21. WHERE filter on generated column
-- ============================================================
select * from t16 where c > 5 order by c;

-- ============================================================
-- 22. Drop the generated column itself (should succeed)
-- ============================================================
create table t17 (a int, b int, c int, d int generated always as (a + b) stored);
alter table t17 drop column d;
desc t17;

-- ============================================================
-- 23. NOT NULL constraint on generated column
-- ============================================================
create table t18 (a int, b int, c int not null generated always as (a + b) stored);
desc t18;
insert into t18 (a, b) values (1, 2);
select * from t18;

-- ============================================================
-- 24. ALTER TABLE CHANGE self-reference prevention
-- ============================================================
create table t19 (a int, b int);
-- Should fail: generated expression references the column being changed
alter table t19 change column a a int generated always as (a + 1) stored;

-- ============================================================
-- 25. ALTER TABLE RENAME COLUMN with generated dependency
-- ============================================================
create table t20 (a int, b int, c int generated always as (a + b) stored);
-- Should fail: column 'a' is referenced by generated column 'c'
alter table t20 rename column a to a2;
-- Should succeed: column 'c' is not referenced by any other generated column
alter table t20 rename column c to c2;
desc t20;

-- ============================================================
-- 26. ALTER TABLE CHANGE COLUMN with generated dependency
-- ============================================================
create table t21 (a int, b int, c int generated always as (a + b) stored);
-- Should fail: column 'a' is referenced by generated column 'c' (name change)
alter table t21 change column a a2 int;
-- Should succeed: the inherited expression is rebound to the new input type
alter table t21 change column a a bigint;
desc t21;
insert into t21(a,b) values (1,2);
select a,b,c from t21;

-- ============================================================
-- 27. ALTER TABLE CHANGE - circular dependency detection
-- ============================================================
create table t22 (a int, b int generated always as (a + 1) stored);
-- Should fail: changing 'a' to reference 'b' creates a cycle (a -> b -> a)
alter table t22 change column a a int generated always as (b + 1) stored;

-- ============================================================
-- 28. CREATE TABLE forward reference to base column
-- ============================================================
-- Should succeed: generated column references base column 'b' defined later
create table t23 (a int, c int generated always as (a + b) stored, b int);
insert into t23 (a, b) values (1, 2);
select * from t23;
desc t23;

-- ============================================================
-- 29. Forward reference to generated column should fail
-- ============================================================
-- Should fail: generated column 'c' references generated column 'd' defined later
create table t24_fail (a int, c int generated always as (d + 1) stored, d int generated always as (a + 1) stored);
-- Should fail: generated column cannot refer to itself
create table t24_self_fail (a int generated always as (a + 1) stored);

-- ============================================================
-- 30. INSERT with generated column = DEFAULT
-- ============================================================
create table t25 (a int, b int, c int generated always as (a + b) stored);
-- Should succeed: DEFAULT value for generated column is allowed
insert into t25 (a, b, c) values (1, 2, default);
select * from t25;
-- Should succeed: multiple rows with DEFAULT
insert into t25 (a, b, c) values (3, 4, default), (5, 6, default);
select * from t25;
-- Should fail: value count still needs to match the explicit column list
insert into t25 (a, b, c) values (7, 8);
-- Should fail: non-DEFAULT value for generated column
insert into t25 (a, b, c) values (9, 10, 99);

-- ============================================================
-- 31. UPDATE SET generated column = DEFAULT
-- ============================================================
create table t26 (a int, b int, c int generated always as (a + b) stored);
insert into t26 (a, b) values (1, 2);
select * from t26;
-- Should succeed: SET gen_col = DEFAULT is allowed
update t26 set a = 10, c = default;
select * from t26;
-- Should fail: SET gen_col = explicit value
update t26 set c = 99;

-- ============================================================
-- 32. Non-deterministic function in generated column
-- ============================================================
-- Should fail: rand() is volatile
create table t27_fail (a int, b double generated always as (rand()) stored);
-- Should fail: uuid() is volatile
create table t28_fail (a int, b varchar(36) generated always as (uuid()) stored);

-- ============================================================
-- 33. ON DUPLICATE KEY UPDATE with generated columns
-- ============================================================
create table t29_dup (a int primary key, b int, c int generated always as (b + 1) stored);
insert into t29_dup (a, b) values (1, 1);
insert into t29_dup (a, b) values (1, 2) on duplicate key update b = values(b);
select * from t29_dup;
insert into t29_dup (a, b) values (1, 3) on duplicate key update c = 99;
insert into t29_dup (a, b) values (1, 4) on duplicate key update c = default, b = values(b);
select * from t29_dup;

-- ============================================================
-- 34. Generated expression cannot refer to AUTO_INCREMENT or variables
-- ============================================================
create table t30_fail (id int auto_increment primary key, x int generated always as (id + 1) stored);
create table t31_fail (a int, b varchar(200) generated always as (@@sql_mode) stored);

-- ============================================================
-- 35. FOREIGN KEY cannot reference a VIRTUAL generated column
-- ============================================================
create table t32_parent (a int, b int generated always as (a + 1) virtual, unique key uk_b (b));
create table t32_child (c int, constraint fk_t32 foreign key (c) references t32_parent (b));

-- ============================================================
-- 36. LOAD DATA with generated columns
-- ============================================================
create table t33_load (a int, b int, c int generated always as (a + b) stored);
load data inline format='csv', data='1,2' into table t33_load fields terminated by ',';
select * from t33_load;
load data inline format='csv', data='3,4,99' into table t33_load fields terminated by ',' (a, b, c);

-- ============================================================
-- 37. ALTER TABLE ADD COLUMN FIRST/AFTER remaps generated col ColPos
-- ============================================================
create table t34_remap (a int, b int, c int generated always as (a + b) stored);
insert into t34_remap (a, b) values (1, 2);
alter table t34_remap add column x int default 0 first;
insert into t34_remap (x, a, b) values (10, 3, 4);
select * from t34_remap;
-- ADD COLUMN AFTER
create table t35_remap (a int, b int, c int generated always as (a * b) stored);
insert into t35_remap (a, b) values (3, 5);
alter table t35_remap add column y int default 0 after a;
insert into t35_remap (a, y, b) values (4, 99, 6);
select * from t35_remap;
-- DROP COLUMN remaps
create table t36_remap (a int, b int, d int, c int generated always as (a + b) stored);
insert into t36_remap (a, b, d) values (1, 2, 99);
alter table t36_remap drop column d;
insert into t36_remap (a, b) values (5, 6);
select * from t36_remap;

-- ============================================================
-- 38. ODKU with generated column in PRIMARY KEY
-- ============================================================
create table t37_odku_pk (a int, b int generated always as (a*2) stored, primary key(b));
insert into t37_odku_pk (a) values (1);
insert into t37_odku_pk (a) values (1) on duplicate key update a=5;
select * from t37_odku_pk;

-- ============================================================
-- 39. MODIFY COLUMN dependency check
-- ============================================================
create table t38_modify (a int, b int, c int generated always as (a + b) stored);
alter table t38_modify modify column a bigint;

-- ============================================================
-- 40. VIRTUAL generated column cannot be PRIMARY KEY
-- ============================================================
create table t39_vpk (a int, b int generated always as (a+1) virtual, primary key(b));

-- ============================================================
-- 41. Qualified column names rejected in generated expression
-- ============================================================
create table t40_qualname (a int, b int generated always as (t40_qualname.a + 1) stored);

-- ============================================================
-- 42. LOAD DATA multi-row correctness
-- ============================================================
create table t41_load_bulk (id int, a int, b int, c int generated always as (a + b) stored);
load data inline format='csv', data='1,10,20\n2,30,40\n3,50,60\n' into table t41_load_bulk fields terminated by ',' (id, a, b);
select count(*) as bad_rows from t41_load_bulk where c != a + b;
select * from t41_load_bulk order by id;

-- ============================================================
-- 43. Large-scale DML churn correctness
-- ============================================================
create table t42_churn (id int primary key, a int, b int, c int generated always as (a + b) stored);
insert into t42_churn (id, a, b) select result, result, result * 2 from generate_series(1, 10000, 1) g;
update t42_churn set a = a + 3 where id % 2 = 0;
update t42_churn set b = b + 5 where id % 5 = 0;
insert into t42_churn (id, a, b) values (1, 7, 8) on duplicate key update a = values(a), b = values(b);
replace into t42_churn (id, a, b) values (2, 9, 10);
select count(*) as bad_rows from t42_churn where c != a + b;
select * from t42_churn where id between 1 and 5 order by id;

-- INPLACE width changes keep the original physical column identity.
create table t_ip_first(v varchar(10), id int primary key);
insert into t_ip_first values ('before', 1);
alter table t_ip_first modify column v varchar(20) first, algorithm=inplace;
insert into t_ip_first values ('after first width', 2);
select v, id from t_ip_first order by id;
select column_name, column_type from information_schema.columns where table_schema=database() and table_name='t_ip_first' order by ordinal_position;
create table t_ip_after(id int primary key, v varchar(10));
insert into t_ip_after values (1, 'before');
alter table t_ip_after modify column v varchar(20) after id, algorithm=inplace;
update t_ip_after set v='after predecessor' where id=1;
select id, v from t_ip_after;
select column_name, column_type from information_schema.columns where table_schema=database() and table_name='t_ip_after' order by ordinal_position;

-- Widened inputs must rebind implicit coercions without rounding off new digits.
create table t_scale_sum(id int primary key, d decimal(10,2), g decimal(20,4) as (d+1) stored, h decimal(21,4) as (g+1) stored, unique key uk(g));
alter table t_scale_sum change d d decimal(12,4), algorithm=copy;
insert into t_scale_sum(id,d) values (1,1.2567), (2,1.2612);
select id, g, h from t_scale_sum force index(uk) where g=2.2567;
select id, g, h from t_scale_sum ignore index(uk) where g=2.2567;
select id, d, g, h from t_scale_sum order by id;

create table t_scale_greatest(id int primary key, d decimal(4,1), e decimal(8,2), g decimal(12,4) as (greatest(d,e)) stored, unique key uk(g));
alter table t_scale_greatest change d d decimal(10,4), algorithm=copy;
insert into t_scale_greatest(id,d,e) values (1,1.2341,0), (2,1.2342,0);
select id, g from t_scale_greatest force index(uk) where g=1.2341;
select id, g from t_scale_greatest ignore index(uk) where g=1.2341;
select id, d, g from t_scale_greatest order by id;

create table t_scale_mixed(id int primary key, d decimal(4,1), e decimal(8,2), total decimal(24,4) as (d+e) stored, gt bool as (d>e) stored, r decimal(8,2) as (cast(d as decimal(8,2))) stored);
alter table t_scale_mixed change d d decimal(20,4), algorithm=copy;
insert into t_scale_mixed(id,d,e) values (1,1.2341,1.23), (2,1.2342,1.23);
select id, total, gt, r from t_scale_mixed order by id;

-- Generated display wrappers follow the changed member encoding.
create table t_gen_enum(id int primary key, v enum('red','blue'), g varchar(12) as (v) stored, g2 varchar(13) as (concat(g,'!')) stored);
insert into t_gen_enum(id,v) values (1,'red'), (2,'blue');
alter table t_gen_enum change v v enum('blue','red'), algorithm=copy;
select id,v,g,g2 from t_gen_enum order by id;
insert into t_gen_enum(id,v) values (3,'blue');
update t_gen_enum set v='red' where id=2;
select id,v,g,g2 from t_gen_enum order by id;
create table t_gen_set(id int primary key, v set('red','blue','green'), g varchar(20) as (v) stored, g2 varchar(21) as (concat(g,'!')) stored);
insert into t_gen_set(id,v) values (1,'red,green'), (2,'blue');
alter table t_gen_set change v v set('green','blue','red'), algorithm=copy;
select id,v,g,g2 from t_gen_set order by id;
insert into t_gen_set(id,v) values (3,'red');
update t_gen_set set v='green,blue' where id=2;
select id,v,g,g2 from t_gen_set order by id;

-- Later clauses can copy a generated definition before its expression is bound.
create table t_clauses(id int primary key, a int, b int, g int as (a) stored);
insert into t_clauses(id,a,b) values (1,1,100);
alter table t_clauses modify g int as (b) stored, rename column g to g2, algorithm=copy;
show create table t_clauses;
select g2 from t_clauses;
alter table t_clauses modify g2 bigint as (b+1) stored, rename column g2 to g3, algorithm=copy;
show create table t_clauses;
select g3 from t_clauses;
alter table t_clauses modify g3 bigint as (b+2) stored, alter column g3 drop default, algorithm=copy;
show create table t_clauses;
select g3 from t_clauses;
alter table t_clauses modify g3 bigint as (b+3) stored, alter column g3 set invisible, algorithm=copy;
show create table t_clauses;
select g3 from t_clauses;
alter table t_clauses add g4 int as (b+4) stored, rename column g4 to g5, algorithm=copy;
show create table t_clauses;
select g5 from t_clauses;

-- Persisted foreign-key names follow the declared column order.
create table t_fk_par(id int primary key);
create table t_fk_ch(id int primary key, pid int, g int as (pid+1) stored, constraint t_fk_one foreign key(pid) references t_fk_par(id));
alter table t_fk_ch add column note int, algorithm=copy;
show create table t_fk_ch;
select instr(rel_createsql, 'FOREIGN KEY (`pid`)') > 0 as correct from mo_catalog.mo_tables where reldatabase=database() and relname='t_fk_ch';
create table t_fk_par2(p1 int, p2 int, primary key(p1,p2));
create table t_fk_ch2(id int primary key, pid1 int, pid2 int, g int as (pid1+1) stored, constraint t_fk_two foreign key(pid2,pid1) references t_fk_par2(p1,p2));
alter table t_fk_ch2 add column note int, algorithm=copy;
show create table t_fk_ch2;
select instr(replace(rel_createsql,' ',''), 'FOREIGNKEY(`pid2`,`pid1`)') > 0 as correct from mo_catalog.mo_tables where reldatabase=database() and relname='t_fk_ch2';

-- Keyword identifiers and keyword literals remain distinct in catalog SQL.
create table t_kw(id int primary key, `NULL` int, `MiX``ed Name` int, g int as (`NULL`) stored, h int as (NULL) stored, j int as (`MiX``ed Name`+1) stored);
insert into t_kw(id,`NULL`,`MiX``ed Name`) values (1,7,8);
alter table t_kw add column note int, algorithm=copy;
show create table t_kw;
select g,h,j from t_kw;
select instr(rel_createsql, 'AS (`NULL`)') > 0 and instr(rel_createsql, 'AS (null)') > 0 as correct from mo_catalog.mo_tables where reldatabase=database() and relname='t_kw';
create table t_kw_part(id int primary key, `SELECT` int, g int as (`SELECT`) stored) partition by range(id) (partition p0 values less than (10));
alter table t_kw_part add partition (partition p1 values less than (20));
alter table t_kw_part add column note int, algorithm=copy;
insert into t_kw_part(id,`SELECT`) values (11,9);
select id,g from t_kw_part;
show create table t_kw_part;

-- COPY recomputes predicates when member ordinals change. Match fresh CREATE.
create table t_enum_eq(id int primary key, v enum('red','blue'), g bool as (v = 'red') stored, g2 int as (g+1) stored, ne bool as (v != 'red') stored, ns bool as (v <=> 'red') stored, key ix(g));
insert into t_enum_eq(id,v) values (1,'red'),(2,'blue'),(3,null);
alter table t_enum_eq change v v enum('blue','red'), algorithm=copy;
insert into t_enum_eq(id,v) values (4,'red'),(5,'blue');
select id,v,g,g2,ne,ns from t_enum_eq order by id;
select id,g2 from t_enum_eq force index(ix) where g=true order by id;
create table t_enum_eq_fresh(id int primary key, v enum('blue','red'), g bool as (v = 'red') stored, g2 int as (g+1) stored, ne bool as (v != 'red') stored, ns bool as (v <=> 'red') stored);
insert into t_enum_eq_fresh(id,v) values (1,'red'),(2,'blue'),(3,null),(4,'red'),(5,'blue');
select count(*) as mismatches from t_enum_eq c join t_enum_eq_fresh f using(id) where not (c.g <=> f.g and c.g2 <=> f.g2 and c.ne <=> f.ne and c.ns <=> f.ns);

create table t_enum_ci(id int primary key, v enum('red','blue') collate utf8mb4_general_ci, g bool as (v = 'RED') stored, g2 int as (g+1) stored, ne bool as (v <> 'RED') stored, ns bool as (v <=> 'RED') stored, key ix(g));
insert into t_enum_ci(id,v) values (1,'red'),(2,'blue'),(3,null);
alter table t_enum_ci change v v enum('blue','red') collate utf8mb4_general_ci, algorithm=copy;
insert into t_enum_ci(id,v) values (4,'red'),(5,'blue');
select id,v,g,g2,ne,ns from t_enum_ci order by id;
select id,g2 from t_enum_ci force index(ix) where g=true order by id;
create table t_enum_ci_fresh(id int primary key, v enum('blue','red') collate utf8mb4_general_ci, g bool as (v = 'RED') stored, g2 int as (g+1) stored, ne bool as (v <> 'RED') stored, ns bool as (v <=> 'RED') stored);
insert into t_enum_ci_fresh(id,v) values (1,'red'),(2,'blue'),(3,null),(4,'red'),(5,'blue');
select count(*) as mismatches from t_enum_ci c join t_enum_ci_fresh f using(id) where not (c.g <=> f.g and c.g2 <=> f.g2 and c.ne <=> f.ne and c.ns <=> f.ns);

create table t_set_cmp(id int primary key, v set('a','b'), g bool as (v = 'a') stored, pos int as (find_in_set('a',v)) stored);
insert into t_set_cmp(id,v) values (1,'a'),(2,'a,b');
alter table t_set_cmp change v v set('b','a'), algorithm=copy;
insert into t_set_cmp(id,v) values (3,'a,b');
select id,v,g,pos from t_set_cmp order by id;
create table t_set_cmp_fresh(id int primary key, v set('b','a'), g bool as (v = 'a') stored, pos int as (find_in_set('a',v)) stored);
insert into t_set_cmp_fresh(id,v) values (1,'a'),(2,'a,b'),(3,'a,b');
select count(*) as mismatches from t_set_cmp c join t_set_cmp_fresh f using(id) where not (c.g <=> f.g and c.pos <=> f.pos);

-- An implicit BIGINT cast must disappear, while the explicit SIGNED cast stays.
create table t_int_dec(id int primary key, a int, g decimal(20,2) as (a+1) stored, rounded bigint as (cast(a as signed)) stored, unique key uk(g));
insert into t_int_dec(id,a) values (1,0);
alter table t_int_dec change a a decimal(10,2), algorithm=copy;
insert into t_int_dec(id,a) values (2,1.25),(3,1.40);
select id,a,g,rounded from t_int_dec order by id;
select id,g from t_int_dec force index(uk) where g=2.25;
select id,g from t_int_dec force index(uk) where g=2.40;
create table t_int_dec_fresh(id int primary key, a decimal(10,2), g decimal(20,2) as (a+1) stored, rounded bigint as (cast(a as signed)) stored);
insert into t_int_dec_fresh(id,a) values (1,0),(2,1.25),(3,1.40);
select count(*) as mismatches from t_int_dec c join t_int_dec_fresh f using(id) where not (c.g <=> f.g and c.rounded <=> f.rounded);

-- Rebuild temporal coercions and the two-argument INTERVAL syntax.
create table t_dt_cmp(id int primary key, dt datetime(1), g bool as (dt = '2024-01-01 00:00:01.2341') stored, a datetime(4) as (date_add(dt,interval 1 second)) stored, b datetime(4) as (dt + interval 1 second) stored);
insert into t_dt_cmp(id,dt) values (1,'2024-01-01 00:00:01.2');
alter table t_dt_cmp change dt dt datetime(4), algorithm=copy;
insert into t_dt_cmp(id,dt) values (2,'2024-01-01 00:00:01.2341');
select id,dt,g,a,b from t_dt_cmp order by id;
create table t_dt_cmp_fresh(id int primary key, dt datetime(4), g bool as (dt = '2024-01-01 00:00:01.2341') stored, a datetime(4) as (date_add(dt,interval 1 second)) stored, b datetime(4) as (dt + interval 1 second) stored);
insert into t_dt_cmp_fresh(id,dt) values (1,'2024-01-01 00:00:01.2'),(2,'2024-01-01 00:00:01.2341');
select count(*) as mismatches from t_dt_cmp c join t_dt_cmp_fresh f using(id) where not (c.g <=> f.g and c.a <=> f.a and c.b <=> f.b);

create table t_ts_cmp(id int primary key, dt datetime(4), ts timestamp(1), g bool as (dt = ts) stored);
insert into t_ts_cmp(id,dt,ts) values (1,'2024-01-01 00:00:01.2000','2024-01-01 00:00:01.2');
alter table t_ts_cmp change ts ts timestamp(4), algorithm=copy;
insert into t_ts_cmp(id,dt,ts) values (2,'2024-01-01 00:00:01.2341','2024-01-01 00:00:01.2341');
select id,g from t_ts_cmp order by id;
create table t_ts_cmp_fresh(id int primary key, dt datetime(4), ts timestamp(4), g bool as (dt = ts) stored);
insert into t_ts_cmp_fresh(id,dt,ts) values (1,'2024-01-01 00:00:01.2000','2024-01-01 00:00:01.2'),(2,'2024-01-01 00:00:01.2341','2024-01-01 00:00:01.2341');
select count(*) as mismatches from t_ts_cmp c join t_ts_cmp_fresh f using(id) where not (c.g <=> f.g);

create table t_kw_mixed(id int primary key, `NULL` int, status int, g int as (ifnull(`NULL`,NULL)+ifnull(`NULL`,NULL)+ifnull(`NULL`,NULL)+ifnull(`NULL`,NULL)+ifnull(`NULL`,NULL)+status) stored);
insert into t_kw_mixed(id,`NULL`,status) values (1,7,1),(2,null,1);
show create table t_kw_mixed;
alter table t_kw_mixed add column note int, algorithm=copy;
show create table t_kw_mixed;
select id,g from t_kw_mixed order by id;

-- COPY must preserve identifier spelling and use the source columns.
create table t_gen_ident(id int primary key, `1` int, `a-b` int, g int as (`1`) stored, h int as (`a-b`) stored);
insert into t_gen_ident(id,`1`,`a-b`) values (1,7,7);
show create table t_gen_ident;
alter table t_gen_ident change `1` `1` bigint, change `a-b` `a-b` bigint, algorithm=copy;
select `1`,g,`a-b`,h from t_gen_ident;
alter table t_gen_ident change `1` `1` int, change `a-b` `a-b` int, modify g int as (`1`) stored, modify h int as (`a-b`) stored, algorithm=copy;
select `1`,g,`a-b`,h from t_gen_ident;

-- Dollar tags and charset introducers must remain quoted in generated SQL.
create table t_gen_lexer(id int primary key, `$x$` varchar(2), `$tag$x$tag$` varchar(2), `$name` int, `_utf8mb4` int, `_id` int, g varchar(4) as (concat(`$x$`,`$tag$x$tag$`)) stored, h varchar(4) as (concat(`$x$`,`$x$`)) stored, n bigint as (`$name`+`_utf8mb4`+`_id`) stored);
insert into t_gen_lexer(id,`$x$`,`$tag$x$tag$`,`$name`,`_utf8mb4`,`_id`) values (1,'a','b',5,7,11);
show create table t_gen_lexer;
select id,g,h,n from t_gen_lexer;
create table t_gen_lexer_like like t_gen_lexer;
insert into t_gen_lexer_like(id,`$x$`,`$tag$x$tag$`,`$name`,`_utf8mb4`,`_id`) values (1,'a','b',5,7,11);
select id,g,h,n from t_gen_lexer_like;
alter table t_gen_lexer change `$name` `$name` bigint, change `_utf8mb4` `_utf8mb4` bigint, change `_id` `_id` bigint, algorithm=copy;
select id,g,h,n from t_gen_lexer;

create table t_gen_chain(id int primary key, a int, g int as (a+1) stored, h bigint as (g+1) stored);
insert into t_gen_chain(id,a) values (1,7);
alter table t_gen_chain modify g bigint as (a+1) stored, algorithm=copy;
select g,h from t_gen_chain;
create table t_gen_chain_fresh(id int primary key, a int, g bigint as (a+1) stored, h bigint as (g+1) stored);
insert into t_gen_chain_fresh(id,a) values (1,7);
select count(*) as mismatches from t_gen_chain c join t_gen_chain_fresh f using(id) where not (c.g <=> f.g and c.h <=> f.h);

create table t_dt_sub(id int primary key, dt datetime(1), g datetime(4) as (date_sub(dt, interval 0.1001 second)) stored);
insert into t_dt_sub(id,dt) values (1,'2024-01-01 00:00:01.2');
alter table t_dt_sub change dt dt datetime(4), algorithm=copy;
insert into t_dt_sub(id,dt) values (2,'2024-01-01 00:00:01.2341');
select id,g from t_dt_sub order by id;
create table t_dt_sub_fresh(id int primary key, dt datetime(4), g datetime(4) as (date_sub(dt, interval 0.1001 second)) stored);
insert into t_dt_sub_fresh(id,dt) values (1,'2024-01-01 00:00:01.2'),(2,'2024-01-01 00:00:01.2341');
select count(*) as mismatches from t_dt_sub c join t_dt_sub_fresh f using(id) where not (c.g <=> f.g);

-- ============================================================
-- 44. Stored generated index backfill, diagnostics and cleanup
-- ============================================================
create table t_gidx(id int primary key, amount int);
insert into t_gidx values(1,4);
alter table t_gidx add doubled int generated always as (amount*2) virtual;
alter table t_gidx add bill int generated always as (doubled+1) stored, add index by_bill(bill);
alter table t_gidx drop column doubled;
select id,bill from t_gidx force index(by_bill) where bill=9;
update t_gidx set amount=6 where id=1;
select id,bill from t_gidx force index(by_bill) where bill=13;
create unique index ux_expr on t_gidx ((abs(amount)));
select id,bill from t_gidx;
drop database test_generated_col;
