-- Issue #36149: finite FLOAT and DOUBLE keys must match during branch apply.
drop snapshot if exists branch_float_keys_lo;
drop snapshot if exists branch_float_keys_hi;
drop database if exists br_float_key_apply;
create database br_float_key_apply;
use br_float_key_apply;

create table f32_base(k float primary key, note varchar(32));
insert into f32_base values (1.25, 'base_conflict'), (2.5, 'base_independent');
data branch create table f32_src from f32_base;
data branch create table f32_pick_literal from f32_base;
data branch create table f32_pick_mixed from f32_base;
data branch create table f32_pick_snapshot from f32_base;
data branch create table f32_merge from f32_base;
update f32_pick_literal set note = 'destination' where k = 1.25;
update f32_pick_mixed set note = 'destination' where k = 1.25;
update f32_pick_snapshot set note = 'destination' where k = 1.25;
update f32_merge set note = 'destination' where k = 1.25;

create table f64_base(k double primary key, note varchar(32));
insert into f64_base values (1, 'base_conflict'), (2.5, 'base_independent');
data branch create table f64_src from f64_base;
data branch create table f64_pick_literal from f64_base;
data branch create table f64_pick_mixed from f64_base;
data branch create table f64_pick_snapshot from f64_base;
data branch create table f64_merge from f64_base;
update f64_pick_literal set note = 'destination' where k = 1;
update f64_pick_mixed set note = 'destination' where k = 1;
update f64_pick_snapshot set note = 'destination' where k = 1;
update f64_merge set note = 'destination' where k = 1;

create snapshot branch_float_keys_lo for account sys;
update f32_src set note = 'source_conflict' where k = 1.25;
update f32_src set note = 'source_independent' where k = 2.5;
insert into f32_src values (3.75, 'source_insert');
update f64_src set note = 'source_conflict' where k = 1;
update f64_src set note = 'source_independent' where k = 2.5;
insert into f64_src values (3.75, 'source_insert');
create snapshot branch_float_keys_hi for account sys;

-- FLOAT: literal PICK selects only the conflict.
data branch pick f32_src into f32_pick_literal keys(1.25) when conflict accept;
select k, note, hex(serial(k)) from f32_pick_literal order by k;

-- FAIL must apply neither row. SKIP must apply the insert only.
data branch pick f32_src into f32_pick_mixed keys(select k from f32_src where note in ('source_conflict', 'source_insert')) when conflict fail;
select k, note, hex(serial(k)) from f32_pick_mixed order by k;
data branch pick f32_src into f32_pick_mixed keys(select k from f32_src where note in ('source_conflict', 'source_insert')) when conflict skip;
select k, note, hex(serial(k)) from f32_pick_mixed order by k;

-- Accept a conflict and an insert in the same subquery-selected batch.
update f32_pick_literal set note = 'destination_again' where k = 1.25;
data branch pick f32_src into f32_pick_literal keys(select k from f32_src where note in ('source_conflict', 'source_insert')) when conflict accept;
select k, note, hex(serial(k)) from f32_pick_literal order by k;

-- MERGE also has an update that only the source made.
data branch merge f32_src into f32_merge when conflict fail;
select k, note, hex(serial(k)) from f32_merge order by k;
data branch merge f32_src into f32_merge when conflict skip;
select k, note, hex(serial(k)) from f32_merge order by k;
data branch merge f32_src into f32_merge when conflict accept;
select k, note, hex(serial(k)) from f32_merge order by k;

-- The snapshot upper bound takes precedence over a later source update.
update f32_src set note = 'after_snapshot' where k = 1.25;
data branch pick f32_src into f32_pick_snapshot between snapshot branch_float_keys_lo and branch_float_keys_hi when conflict accept;
select k, note, hex(serial(k)) from f32_pick_snapshot order by k;

-- DOUBLE: literal PICK selects only the conflict.
data branch pick f64_src into f64_pick_literal keys(1) when conflict accept;
select k, note, hex(serial(k)) from f64_pick_literal order by k;

-- FAIL must apply neither row. SKIP must apply the insert only.
data branch pick f64_src into f64_pick_mixed keys(select k from f64_src where note in ('source_conflict', 'source_insert')) when conflict fail;
select k, note, hex(serial(k)) from f64_pick_mixed order by k;
data branch pick f64_src into f64_pick_mixed keys(select k from f64_src where note in ('source_conflict', 'source_insert')) when conflict skip;
select k, note, hex(serial(k)) from f64_pick_mixed order by k;

-- Accept a conflict and an insert in the same subquery-selected batch.
update f64_pick_literal set note = 'destination_again' where k = 1;
data branch pick f64_src into f64_pick_literal keys(select k from f64_src where note in ('source_conflict', 'source_insert')) when conflict accept;
select k, note, hex(serial(k)) from f64_pick_literal order by k;

-- MERGE also has an update that only the source made.
data branch merge f64_src into f64_merge when conflict fail;
select k, note, hex(serial(k)) from f64_merge order by k;
data branch merge f64_src into f64_merge when conflict skip;
select k, note, hex(serial(k)) from f64_merge order by k;
data branch merge f64_src into f64_merge when conflict accept;
select k, note, hex(serial(k)) from f64_merge order by k;

-- The snapshot upper bound takes precedence over a later source update.
update f64_src set note = 'after_snapshot' where k = 1;
data branch pick f64_src into f64_pick_snapshot between snapshot branch_float_keys_lo and branch_float_keys_hi when conflict accept;
select k, note, hex(serial(k)) from f64_pick_snapshot order by k;

-- A composite key combines finite values and extreme bit patterns.
create table composite_base(f32 float, f64 double, tag int, note varchar(32), primary key(f32, f64, tag));
insert into composite_base values (bit_cast(unhex('ffff7f7f') as float), bit_cast(unhex('0100000000000000') as double), 1, 'positive_max');
insert into composite_base values (bit_cast(unhex('ffff7fff') as float), bit_cast(unhex('ffffffffffffef7f') as double), 2, 'negative_max');
insert into composite_base values (bit_cast(unhex('01000000') as float), 1, 3, 'subnormal');
insert into composite_base values (bit_cast(unhex('0000807f') as float), bit_cast(unhex('000000000000f0ff') as double), 4, 'infinity');
-- New keys must distinguish the two zeros by tag under 4.2-dev uniqueness rules.
insert into composite_base values (0, 0, 6, 'positive_zero');
insert into composite_base values (bit_cast(unhex('00000080') as float), bit_cast(unhex('0000000000000080') as double), 5, 'negative_zero');
data branch create table composite_src from composite_base;
data branch create table composite_dst from composite_base;
update composite_src set note = concat(note, '_updated') where note != 'negative_zero';
update composite_dst set note = concat(note, '_dst') where tag = 1;
data branch merge composite_src into composite_dst when conflict accept;
select tag, note, hex(serial(f32)), hex(serial(f64)) from composite_dst order by tag, note;

-- Other key types share the predicate formatter.
create table control_base(d decimal(10,2), i int, e enum('one', 'two'), b binary(2), note varchar(16), primary key(d, i, e, b));
insert into control_base values (1.25, 1, 'one', x'6100', 'base'), (1.25, 1, 'one', x'6200', 'peer');
data branch create table control_src from control_base;
data branch create table control_dst from control_base;
update control_src set note = 'source' where b = x'6100';
update control_dst set note = 'destination' where b = x'6100';
data branch pick control_src into control_dst keys(select d, i, cast(e as unsigned), b from control_src where note = 'source') when conflict accept;
select d, i, e, hex(b), note from control_dst order by b;

drop snapshot branch_float_keys_hi;
drop snapshot branch_float_keys_lo;
drop database br_float_key_apply;
