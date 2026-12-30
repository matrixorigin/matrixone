-- @suite

-- @case
-- @desc: Issue 32464 unary BINARY preserves unsized bytes and downstream keys
-- @label:bvt

drop database if exists issue_32464_unary_binary_width;
create database issue_32464_unary_binary_width;
use issue_32464_unary_binary_width;

create table width_values (
  id int primary key,
  expected_bytes int,
  vc varchar(600),
  tx text,
  bl blob
);
insert into width_values values
  (0, 0, '', '', ''),
  (1, 1, repeat('x', 1), repeat('x', 1), repeat('x', 1)),
  (2, 254, repeat('x', 254), repeat('x', 254), repeat('x', 254)),
  (3, 255, repeat('x', 255), repeat('x', 255), repeat('x', 255)),
  (4, 256, repeat('x', 256), repeat('x', 256), repeat('x', 256)),
  (5, 300, repeat('x', 300), repeat('x', 300), repeat('x', 300)),
  (6, 512, repeat('x', 512), repeat('x', 512), repeat('x', 512)),
  (7, 258, repeat('中', 86), repeat('中', 86), repeat('中', 86)),
  (8, 258, unhex(concat(repeat('61', 255), '006263')),
     unhex(concat(repeat('61', 255), '006263')),
     unhex(concat(repeat('61', 255), '006263'))),
  (9, null, null, null, null);

-- Exact HEX equality covers every byte; lengths cover the empty and NULL cases.
select id, expected_bytes, length(vc) as source_len,
       length(binary vc) as unary_len, length(binary(vc)) as function_len,
       length(cast(vc as binary)) as cast_len,
       length(convert(vc using binary)) as convert_len,
       hex(binary vc) = hex(vc) as unary_bytes,
       hex(binary(vc)) = hex(cast(vc as binary)) as function_cast_bytes,
       hex(convert(vc using binary)) = hex(vc) as convert_bytes
from width_values order by id;

select id, expected_bytes, length(tx) as source_len,
       length(binary tx) as unary_len, length(binary(tx)) as function_len,
       length(cast(tx as binary)) as cast_len,
       length(convert(tx using binary)) as convert_len,
       hex(binary tx) = hex(tx) as unary_bytes,
       hex(binary(tx)) = hex(cast(tx as binary)) as function_cast_bytes,
       hex(convert(tx using binary)) = hex(tx) as convert_bytes
from width_values order by id;

select id, expected_bytes, length(bl) as source_len,
       length(binary bl) as unary_len, length(binary(bl)) as function_len,
       length(cast(bl as binary)) as cast_len,
       length(convert(bl using binary)) as convert_len,
       hex(binary bl) = hex(bl) as unary_bytes,
       hex(binary(bl)) = hex(cast(bl as binary)) as function_cast_bytes,
       hex(convert(bl using binary)) = hex(bl) as convert_bytes
from width_values order by id;

-- Constant folding and NULL propagation use the same unsized contract.
select length(binary repeat('x', 512)) as unary_len,
       length(binary(repeat('x', 512))) as function_len,
       hex(binary repeat('x', 512)) = hex(repeat('x', 512)) as unary_bytes,
       hex(binary(repeat('x', 512))) = hex(cast(repeat('x', 512) as binary)) as function_cast_bytes;
select binary null is null as unary_null,
       binary(null) is null as function_null,
       cast(null as binary) is null as cast_null;

-- Reuse one prepared statement with changing bindings, including empty and NULL.
prepare repeated_binary from 'select length(binary ?), length(binary(?)), length(cast(? as binary)), length(convert(? using binary)), hex(binary ?) = hex(cast(? as binary))';
set @p1 = '';
set @p2 = @p1, @p3 = @p1, @p4 = @p1, @p5 = @p1, @p6 = @p1;
execute repeated_binary using @p1, @p2, @p3, @p4, @p5, @p6;
set @p1 = repeat('x', 255);
set @p2 = @p1, @p3 = @p1, @p4 = @p1, @p5 = @p1, @p6 = @p1;
execute repeated_binary using @p1, @p2, @p3, @p4, @p5, @p6;
set @p1 = repeat('x', 256);
set @p2 = @p1, @p3 = @p1, @p4 = @p1, @p5 = @p1, @p6 = @p1;
execute repeated_binary using @p1, @p2, @p3, @p4, @p5, @p6;
set @p1 = repeat('中', 86);
set @p2 = @p1, @p3 = @p1, @p4 = @p1, @p5 = @p1, @p6 = @p1;
execute repeated_binary using @p1, @p2, @p3, @p4, @p5, @p6;
set @p1 = unhex(concat(repeat('61', 255), '006263'));
set @p2 = @p1, @p3 = @p1, @p4 = @p1, @p5 = @p1, @p6 = @p1;
execute repeated_binary using @p1, @p2, @p3, @p4, @p5, @p6;
set @p1 = null;
set @p2 = @p1, @p3 = @p1, @p4 = @p1, @p5 = @p1, @p6 = @p1;
execute repeated_binary using @p1, @p2, @p3, @p4, @p5, @p6;
deallocate prepare repeated_binary;

-- Two keys differ only after byte 255. All downstream consumers must keep them apart.
create table distinct_keys (id int primary key, k text, amount decimal(12,2));
insert into distinct_keys values
  (1, concat(repeat('x', 255), 'a'), 10),
  (2, concat(repeat('x', 255), 'b'), 20);

select right(hex(binary k), 8) as key_tail, count(*), sum(amount)
from distinct_keys group by binary k order by key_tail;
select right(hex(cast(k as binary)), 8) as key_tail, count(*), sum(amount)
from distinct_keys group by cast(k as binary) order by key_tail;
select count(distinct binary k) as unary_distinct,
       count(distinct cast(k as binary)) as cast_distinct
from distinct_keys;
select a.id as left_id, b.id as right_id
from distinct_keys a join distinct_keys b on binary a.k = binary b.k
order by a.id, b.id;
select id, count(*) over (partition by binary k) as partition_count
from distinct_keys order by id;

-- Unary-only CTAS must expose a restorable type, not an internal negative width.
create table saved as
select id, binary k as bk from distinct_keys;
select column_name, column_type, is_nullable
from information_schema.columns
where table_schema = 'issue_32464_unary_binary_width' and table_name = 'saved'
order by ordinal_position;
show create table saved;

-- This is the SHOW CREATE output for saved with only the table name changed.
create table saved_replay (
  `id` int NOT NULL,
  `bk` longblob DEFAULT NULL
);
insert into saved_replay select id, bk from saved;
select count(*) as copied_rows from saved_replay;
select s.id, hex(s.bk) = hex(r.bk) as copied_bytes_equal,
       length(s.bk) = length(r.bk) as copied_lengths_equal
from saved s join saved_replay r on s.id = r.id order by s.id;
select id, length(bk), right(hex(bk), 8) as bk_tail from saved order by id;
select id, length(k), right(hex(k), 8) as source_tail
from distinct_keys order by id;

-- Replayed output remains nullable and accepts long, short, NUL, and NULL writes.
insert into saved_replay values
  (3, repeat('y', 512)),
  (4, 'z'),
  (5, unhex(concat(repeat('61', 255), '006263'))),
  (6, null);
show create table saved_replay;
select length(bk), hex(bk) = hex(repeat('y', 512)) as long_bytes_equal
from saved_replay where id = 3;
select length(bk), hex(bk) = hex('z') as short_bytes_equal
from saved_replay where id = 4;
select length(bk), hex(bk) = hex(unhex(concat(repeat('61', 255), '006263'))) as nul_bytes_equal
from saved_replay where id = 5;
select bk is null as null_inserted from saved_replay where id = 6;

-- Wide binary values must not pass through VARCHAR before unary evaluation.
create table wide_blob (id int primary key, b mediumblob);
insert into wide_blob values
  (1, repeat('x', 65535)),
  (2, repeat('x', 65536)),
  (3, concat(repeat('x', 65536), 'a')),
  (4, unhex(concat(repeat('61', 65535), '00'))),
  (5, null);
select id, length(b) as source_len,
       length(binary b) as unary_len, length(binary(b)) as function_len,
       length(cast(b as binary)) as cast_len,
       right(hex(binary b), 8) as unary_tail,
       hex(binary b) = hex(b) as unary_bytes,
       hex(binary(b)) = hex(cast(b as binary)) as function_cast_bytes
from wide_blob order by id;
create table wide_saved as select id, binary b as bk from wide_blob;
select column_name, column_type, is_nullable
from information_schema.columns
where table_schema = 'issue_32464_unary_binary_width' and table_name = 'wide_saved'
order by ordinal_position;
select s.id, length(s.bk), right(hex(s.bk), 8) as saved_tail,
       hex(s.bk) = hex(w.b) as saved_bytes
from wide_saved s join wide_blob w on s.id = w.id order by s.id;
select id, length(b), right(hex(b), 8) as source_tail
from wide_blob order by id;

-- Explicit fixed-width casts retain their independent padding semantics.
select hex(cast('AZ' as binary(4))) as cast_fixed_hex,
       length(cast('AZ' as binary(4))) as cast_fixed_len,
       hex(convert('AZ', binary(4))) as convert_fixed_hex,
       length(convert('AZ', binary(4))) as convert_fixed_len;

select 1;
drop database issue_32464_unary_binary_width;
