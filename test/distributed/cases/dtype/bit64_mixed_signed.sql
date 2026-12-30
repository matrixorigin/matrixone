drop database if exists bit64_mixed_signed;
create database bit64_mixed_signed;
use bit64_mixed_signed;

create table bits(id int primary key,v bit(64), i int, j bigint, key v_idx(v));
insert into bits values
  (1,9223372036854775808,-1,9223372036854775807),
  (2,18446744073709551615,1,-9223372036854775808),
  (3,9223372036854775807,1,9223372036854775807),
  (4,1,-1,1),
  (5,0,-1,0),
  (6,null,0,0);

-- Issue #36723, compared with the ordinary and explicitly unsigned forms.
select v=1,v<=>1,cast(v as unsigned)<=>1,if(id=1,v,1)+0,v>=-1 from bits where id=1;
-- Both directions use an exact common domain for every signed width.
select id,v<=>j,j<=>v,v>=i,i<=v,v<j,j>v,v<>i from bits order by id;
select id,v>=cast(-1 as tinyint),cast(-1 as smallint)<=v from bits order by id;
select id,v between i and j,i between v and j,v between -1 and 18446744073709551615,v not between i and j from bits order by id;
-- An untyped NULL bound must not narrow the known BIT/signed pair.
select id,j between v and null as upper_null,j between null and v as lower_null,
  v between j and null as bit_upper_null,v between null and j as bit_lower_null
  from bits order by id;
select id,j between v and cast(null as signed) as typed_upper,
  j between cast(null as signed) and v as typed_lower,
  j not between v and null as neg_upper,j not between null and v as neg_lower
  from bits order by id;
select id from bits where (j between v and null) is false order by id;
select id,v<=>null,null<=>v,v=cast(1 as bit(64)) from bits order by id;
select id,if(id=1,v,-1),if(id=2,-1,v),if(id=2,v,j) from bits order by id;

-- The invalid value in the losing arm must not force a conversion.
select if(id=1,v,cast(v as signed)) from bits where id=1;
-- Same-kind BIT and CASE remain on their original path.
select cast(if(id=1, v, cast(1 as bit(64))) as unsigned),case when id=1 then cast(1 as bit(64)) else -1 end
  from bits where id=1;

select id from bits force index(v_idx) where v=1 order by id;
select id from bits where v<=>cast(-1 as signed) order by id;
select id from bits where v>=cast(-1 as signed) order by id;
create table bit_pk(v bit(64) primary key);
insert into bit_pk values (0),(1),(9223372036854775808),(18446744073709551615);
select cast(v as unsigned) from bit_pk where v=1;
select cast(v as unsigned) from bit_pk where v<=>-1;
select cast(v as unsigned) from bit_pk where v>=-1 order by v;
create table ints(id int primary key, v bigint);
insert into ints values (10,9223372036854775807),(11,-1),(12,1);
select bits.id,ints.id from bits join ints on bits.v=ints.v order by bits.id,ints.id;

prepare st from 'select id,v<=>?,v>=?,if(id=2,v,cast(? as signed)) from bits where id in (2,4) order by id';
set @n=1;
execute st using @n,@n,@n;
set @n=-1;
execute st using @n,@n,@n;
set @n=null;
execute st using @n,@n,@n;
deallocate prepare st;

-- Adding a fresh partition must retain the same executable mixed key.
create table bit_part(i bigint,v bit(64))
partition by range(length(serial(if(i=1,v,i)))) (partition p0 values less than(6));
alter table bit_part add partition (partition p1 values less than(30));
insert into bit_part values(1,1),(2,2),(-1,4);
select i,cast(v as unsigned) from `%!%p0%!%bit_part` order by i;
select i,cast(v as unsigned) from `%!%p1%!%bit_part` order by i;

drop database bit64_mixed_signed;
