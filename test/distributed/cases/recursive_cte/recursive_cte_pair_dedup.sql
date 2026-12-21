-- UNION keeps each pair of two integer columns once: in a bit matrix while
-- the pairs are dense, in packed keys after they get sparse. Rows are checked
-- against a direct computation.
drop database if exists cte_pair_dedup;
create database cte_pair_dedup;
use cte_pair_dedup;

-- A tree: root 0, then 4 generations of 60 vertices, id = 1000 * generation + i,
-- each with a parent in the generation before.
create table v (id bigint primary key, gen int);
insert into v values (0, 0);
insert into v select 1000 * g.result + i.result, g.result
from generate_series(1, 4, 1) g, generate_series(0, 59, 1) i;
create table par (parent bigint, child bigint);
insert into par select case when gen = 1 then 0 else 1000 * (gen - 1) + (id % 1000 * 7 + gen) % 60 end, id
from v where gen > 0;

-- Same generation: siblings, and children of a same-generation pair. With one
-- root these are all pairs of one generation below the root: 4 * 60 * 60,
-- none of them extra or missing.
with recursive sg(x, y) as (
    select a.child, b.child from par a join par b on a.parent = b.parent
    union
    select a.child, b.child from sg join par a on a.parent = sg.x join par b on b.parent = sg.y
)
select count(*), count(distinct x), count(distinct y) from sg;

select count(*) from (
    with recursive sg(x, y) as (
        select a.child, b.child from par a join par b on a.parent = b.parent
        union
        select a.child, b.child from sg join par a on a.parent = sg.x join par b on b.parent = sg.y
    )
    select x, y from sg
    except
    select a.id, b.id from v a join v b on a.gen = b.gen where a.gen > 0
) extra;

select count(*) from (
    select a.id, b.id from v a join v b on a.gen = b.gen where a.gen > 0
    except
    select x, y from (
        with recursive sg(x, y) as (
            select a.child, b.child from par a join par b on a.parent = b.parent
            union
            select a.child, b.child from sg join par a on a.parent = sg.x join par b on b.parent = sg.y
        )
        select x, y from sg
    ) found
) missing;

-- A closure over 2,000 chains of 10 vertices: 18,000 sources of a few
-- targets each, sparse enough to move to packed keys. 2,000 * 45 pairs.
create table e (src int, dst int);
insert into e select result, result + 1 from generate_series(0, 19998, 1) g where (result + 1) % 10 != 0;
with recursive reach(s, t) as (
    select src, dst from e
    union
    select reach.s, e.dst from reach join e on e.src = reach.t
)
select count(*), sum(t - s), max(t - s) from reach;

select count(*) from (
    with recursive reach(s, t) as (
        select src, dst from e
        union
        select reach.s, e.dst from reach join e on e.src = reach.t
    )
    select s, t from reach
    except
    select a.result, a.result div 10 * 10 + d.result from generate_series(0, 19999, 1) a, generate_series(0, 9, 1) d
    where a.result div 10 * 10 + d.result > a.result
) extra;

select count(*) from (
    select a.result, a.result div 10 * 10 + d.result from generate_series(0, 19999, 1) a, generate_series(0, 9, 1) d
    where a.result div 10 * 10 + d.result > a.result
    except
    select s, t from (
        with recursive reach(s, t) as (
            select src, dst from e
            union
            select reach.s, e.dst from reach join e on e.src = reach.t
        )
        select s, t from reach
    ) found
) missing;

-- NULL is a value of its own in each column.
with recursive r(a, b) as (
    select cast(null as int), 1
    union
    select a, case when b < 5 then b + 1 else 1 end from r
)
select a, b from r order by b;

with recursive r(a, b) as (
    select cast(null as bigint), cast(null as int)
    union
    select case when a is null then 1 else a end, b from r
    union
    select a, case when b is null then 7 else b end from r
)
select a, b from r order by a, b;

drop database cte_pair_dedup;
