-- @suite
-- @setup
drop database if exists replace_claims;
create database replace_claims;
use replace_claims;

-- Every conflict claim needs a valid row, even when a later key wins.
set @save_mode = @@session.sql_mode;
set session sql_mode = '';
create table claims_src(seq int primary key, i int, k int, v int, d date);
insert into claims_src values (1,1,10,null,'0000-00-00'),(2,2,10,20,'2024-01-02'),(3,2,20,30,'2024-01-03');
set session sql_mode = 'STRICT_TRANS_TABLES,NO_ZERO_DATE';
create table claims_dst(i int primary key, k int unique, v int not null, d date);
insert into claims_dst values(1,99,7,null);
replace into claims_dst(i,k,v) select i,k,v from claims_src where seq=1;
replace into claims_dst(i,k,v) select i,k,v from claims_src order by seq;
replace into claims_dst select i,k,11,d from claims_src order by seq;
-- A NULL input PK must never become a delete-only marker.
replace into claims_dst(i,k,v) select v,99,11 from claims_src where seq=1;
select i,k,v from claims_dst order by i;
select i from claims_dst where k=99;
replace into claims_dst(i,k,v) select i,k,coalesce(v,11) from claims_src order by seq;
select i,k,v from claims_dst order by i;

-- The single-key DEDUP path needs the same input checks.
create table only_pk(i int primary key, v int not null);
insert into only_pk values (1,7);
replace into only_pk select 1,v from claims_src order by seq;
select * from only_pk;
set session sql_mode = @save_mode;

-- A discarded input still displaced its predecessor. Reuse both freed keys.
create table r(i int primary key, k int unique);
replace into r values (1,1),(2,1),(2,2);
select * from r order by i;
insert into r values (1,1);
select * from r order by i;
truncate table r;
replace into r values (1,1),(1,2),(2,2);
select * from r order by i;

-- The middle row alone conflicts with stored row 9. Its old index entries
-- must be deleted even though row 2 is replaced a second time.
create table victims(i int primary key, k int unique, x int unique, v varchar(12), key sk(v));
insert into victims values (9,9,77,'old'), (7,8,90,'keep');
begin;
replace into victims values (1,1,3,'first'),(2,1,77,'bridge'),(2,2,4,'last');
select * from victims order by i;
insert into victims values (9,9,77,'again'), (1,1,3,'reused');
select * from victims order by i;
rollback;
select * from victims order by i;

-- Validate the displaced input against the current partitions. Inspect both
-- local unique indexes so a stale key or a write to the wrong side is visible.
create table routed(c int primary key, d int unique) partition by list(c) (partition p1 values in (1,2), partition p2 values in (3,4));
insert into routed values (1,99);
set @lo=(select index_table_name from mo_catalog.mo_indexes where name='d' and table_id=(select rel_id from mo_catalog.mo_tables where reldatabase=database() and relname='%!%p1%!%routed'));
set @hi=(select index_table_name from mo_catalog.mo_indexes where name='d' and table_id=(select rel_id from mo_catalog.mo_tables where reldatabase=database() and relname='%!%p2%!%routed'));
set @q=concat('select 1 as part, t.* from `',@lo,'` t union all select 2, t.* from `',@hi,'` t order by 1,2');
prepare local_keys from @q;
prepare claim from 'replace into routed values (?,10),(1,10)';
set @c=9;
execute claim using @c;
select * from routed order by c;
execute local_keys;
set @c=2;
begin;
execute claim using @c;
select * from routed order by c;
execute local_keys;
rollback;
begin;
replace into routed values (1,10),(2,10);
select * from routed order by c;
execute local_keys;
insert into routed values (1,99);
rollback;
execute local_keys;
replace into routed values (1,10),(3,10);
select * from routed order by c;
execute local_keys;
replace into routed values (2,10);
select * from routed order by c;
execute local_keys;
deallocate prepare local_keys;
set @c=9;
alter table routed add partition (partition p3 values in (9));
execute claim using @c;
alter table routed drop partition p3;
execute claim using @c;
deallocate prepare claim;
select * from routed order by c;

-- A single conflict key takes the merged scan. Its partition expression
-- uses neither the PK nor the first input column.
create table shifted(id int primary key, p int) partition by range(p) (partition lo values less than (10), partition hi values less than (20));
insert into shifted values (1,1),(2,11);
replace into shifted values (1,25),(1,12);
select * from shifted order by id;
replace into shifted values (1,12),(2,3);
select * from shifted where p<10 order by id;
select * from shifted where p>=10 order by id;

-- Two secondary keys, nullable values and an explicitly ordered source.
create table source_rows(pos int primary key, a int, b int);
insert into source_rows values (3,2,2),(2,2,1),(1,1,1),(4,3,null),(5,4,null);
create table secondary_keys(a int, b int, unique key ub(b), unique key ua(a));
replace into secondary_keys select a,b from source_rows order by pos;
select * from secondary_keys order by a;

-- Comparison keys use the same normalized composite value as DML.
create table compound(i int primary key, k double, g int, unique key uk(k,g));
replace into compound values(1,-0.0,1),(2,0.0,1),(2,2.0,1),(3,2.0,2);
select i,g from compound order by i;

-- The delete-only mask must preserve storage types even when CASE promotes the value.
create table promoted(i int primary key, k year unique);
replace into promoted values(1,2020),(2,2020),(2,0);
select i from promoted where k = 0 order by i;
insert into promoted values(1,2020);
select i from promoted where k = 2020 order by i;
-- Repeated matches delete the stored row once, even with a redundant key.
truncate table r;
insert into r values (9,1),(5,4);
replace into r values (9,1),(9,1);
select row_count();

-- SET NULL must rewrite each child once, regardless of the number of matches.
-- Scan the full table because a primary-key lookup can hide duplicate rows.
create table c(j int primary key, p int, key ix(p), foreign key(p) references r(i) on delete set null);
insert into c values (1,9),(2,5),(3,9);
begin;
replace into r values (1,1),(2,1);
select * from c order by j;
rollback;
select * from c order by j;
replace into r values (1,1),(9,2);
select * from r order by i;
select * from c order by j;
drop table c;

-- Both cascade paths own the same physical delete and its index entries.
create table d(j int primary key, a int, b int, u int unique, foreign key(a) references r(i) on delete cascade, foreign key(b) references r(i) on delete cascade);
insert into d values (1,9,5,11),(2,5,9,12),(3,9,9,13),(4,5,5,14);
replace into r values (9,2),(9,2);
select * from d order by j;
insert into d values (1,9,5,11),(2,5,9,12),(3,9,9,13);
drop table d;

-- A child matched by both actions must not be reinserted. Another child
-- matched only by SET NULL must keep its unrelated unique key.
create table mixed(j int primary key, a int, b int, u int unique, foreign key(b) references r(i) on delete set null, foreign key(a) references r(i) on delete cascade);
insert into mixed values (1,9,5,11),(2,5,9,12),(3,9,9,13),(4,5,5,14);
replace into r values (9,2),(9,2);
select * from mixed order by j;
insert into mixed values (1,9,5,11),(3,9,9,13);
drop table mixed;

-- A single lookup key can repeat too. A multipart secondary index requires
-- the old image from the lookup rather than the merged PK scan.
create table p(i int primary key, k int, key sk(k,i));
create table single_child(j int primary key, p int, foreign key(p) references p(i) on delete set null);
insert into p values (9,1);
insert into single_child values (1,9);
replace into p values (9,2),(9,3);
select * from p;
select * from single_child;

-- Row 5 is both a child of row 9 and a target. Only the other children
-- survive. Reusing its key must not resurrect the old child.
create table t(i int primary key, k int unique, ref int, key ix(ref), foreign key(ref) references t(i) on delete set null);
insert into t values (9,1,null),(5,2,9),(8,8,5),(4,4,9);
replace into t values (1,1,null),(2,1,null),(2,2,null);
select * from t order by i;
insert into t values (9,1,null),(5,5,null);
-- A cascade reaches both mixed-action grandchildren. Reversing the FK
-- declarations must preserve the same survivors and release both unique keys.
create table branch_b(i int primary key, p int, foreign key(p) references r(i) on delete cascade);
insert into branch_b values (9,9),(5,5);
create table branch_a(i int primary key, p int, foreign key(p) references r(i) on delete cascade);
insert into branch_a values (9,9),(5,5);
create table nested_a(j int primary key, a int, b int, u int unique, foreign key(a) references branch_a(i) on delete cascade, foreign key(b) references branch_a(i) on delete set null);
insert into nested_a values (1,9,5,11),(2,5,9,12),(3,9,9,13),(4,5,5,14);
create table nested_b(j int primary key, a int, b int, u int unique, foreign key(b) references branch_b(i) on delete set null, foreign key(a) references branch_b(i) on delete cascade);
insert into nested_b values (1,9,5,11),(2,5,9,12),(3,9,9,13),(4,5,5,14);
-- Two branches reach row 3. A delete wins over an update, while two
-- SET NULL actions must update the same physical row together.
create table both_paths(j int primary key, a int, b int, u int unique, foreign key(b) references branch_b(i) on delete set null, foreign key(a) references branch_a(i) on delete cascade);
insert into both_paths values (1,9,5,11),(2,5,9,12),(3,9,9,13),(4,5,5,14);
create table both_columns(j int primary key, a int, b int, u int unique, foreign key(a) references branch_a(i) on delete set null, foreign key(b) references branch_b(i) on delete set null);
insert into both_columns values (1,9,5,11),(2,5,9,12),(3,9,9,13),(4,5,5,14);
-- Equal values in a table without a declared key must remain separate rows.
create table twins(a int, b int, foreign key(a) references branch_a(i) on delete set null, foreign key(b) references branch_b(i) on delete set null);
insert into twins values (9,9),(9,9),(9,5),(5,9),(5,5);
begin;
replace into r values (9,2),(9,2);
select * from nested_a order by j;
insert into nested_a values (1,5,5,11),(3,5,5,13);
select * from nested_b order by j;
insert into nested_b values (1,5,5,11),(3,5,5,13);
select * from both_paths order by j;
insert into both_paths values (1,5,5,11),(3,5,5,13);
select * from both_columns order by j;
select * from twins order by a,b;
rollback;
select * from nested_b order by j;
select * from both_columns order by j;

-- SET NULL can change a referenced unique key. A grandchild reached
-- by both ON DELETE and ON UPDATE must have one final physical action.
create table src(i int primary key);
create table via(i int primary key, p int unique, foreign key(p) references src(i) on delete set null);
create table dst(j int primary key, a int, b int, u int unique, foreign key(a) references src(i) on delete cascade, foreign key(b) references via(p) on update set null);
insert into src values (9),(5);
insert into via values (91,9),(51,5);
insert into dst values (1,9,5,11),(2,5,9,12),(3,9,9,13),(4,5,5,14);
-- UPDATE CASCADE must change just the affected key component.
create table pair_ref(i int primary key, a int, b int, unique key ab(a,b), foreign key(a) references src(i) on delete set null, foreign key(b) references src(i) on delete set null);
create table pair_dst(i int primary key, x int, y int, foreign key(x,y) references pair_ref(a,b) on update cascade);
insert into pair_ref values (1,9,5),(2,5,9),(3,9,9),(4,5,5);
insert into pair_dst select * from pair_ref;
begin;
replace into src values (9),(9);
select * from dst order by j;
insert into dst values (1,5,5,11),(3,5,5,13);
select * from pair_dst order by i;
rollback;
select * from dst order by j;
create table restrict_dst(i int primary key, x int, foreign key(x) references via(p) on update restrict);
insert into restrict_dst values (1,9);
replace into src values (9),(9);
select * from via order by i;
select * from dst order by j;

drop database replace_claims;
