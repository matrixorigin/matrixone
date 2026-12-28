-- @case
-- @desc: Decimal bindings preserve integer equality, parameter order and NULL.
-- @label:bvt
drop table if exists decimal_keys;
create table decimal_keys(id bigint primary key, k bigint unsigned, v int);
insert into decimal_keys values (42,42,0),(43,null,0),(9007199254740992,0,0),(9007199254740993,18446744073709551615,0);
prepare lookup_id from 'select id from decimal_keys where id=?';
prepare lookup_k from 'select id from decimal_keys where not (?=k) order by id';
prepare update_id from 'update decimal_keys set v=? where id=?';
set @whole=cast(42.00 as decimal(22,2)), @frac=cast(42.50 as decimal(22,2)), @large=cast(9007199254740993.00 as decimal(22,2));
set @maximum=cast(18446744073709551615.00 as decimal(22,2)), @n=null, @v=7;
execute lookup_id using @whole;
execute lookup_id using @large;
execute lookup_id using @frac;
execute lookup_id using @n;
execute lookup_id using @v;
execute lookup_id using @whole;
execute lookup_k using @frac;
execute lookup_k using @maximum;
execute lookup_k using @n;
prepare derived_key from 'select d.`id + 1` from (select id+1 from decimal_keys where id=?) d';
set @i=42;
execute derived_key using @i;
execute derived_key using @whole;
execute derived_key using @frac;
execute derived_key using @n;
execute derived_key using @i;
deallocate prepare derived_key;
begin;
execute update_id using @v,@frac;
execute update_id using @v,@large;
select id from decimal_keys where v=7;
rollback;
select id from decimal_keys where v=7;
deallocate prepare lookup_id;
deallocate prepare lookup_k;
deallocate prepare update_id;
drop table decimal_keys;
