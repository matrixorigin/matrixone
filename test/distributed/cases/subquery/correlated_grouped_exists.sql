drop database if exists correlated_grouped_exists;
create database correlated_grouped_exists;
use correlated_grouped_exists;

create table outer_t(k int);
create table inner_t(k int, g int);
insert into outer_t values (1),(2),(3),(4),(null);
insert into inner_t values (1,1),(2,1),(3,1);

-- A range admits multiple rows of the same SQL group before HAVING.
select count(*) as matches from outer_t o where exists (
    select max(i.k) from inner_t i where i.k < o.k group by i.g having count(*) >= 2
);
select o.k from outer_t o where exists (
    select max(i.k) from inner_t i where i.k < o.k group by i.g having count(*) >= 2
) order by o.k;
select o.k from outer_t o where not exists (
    select max(i.k) from inner_t i where i.k < o.k group by i.g having count(*) >= 2
) order by o.k;

-- Both outer ROLLUP implementations retain the grand total.
set session rollup_algorithm = 'SORT';
select count(*) as cnt from outer_t o where exists (
    select max(i.k) from inner_t i where i.k < o.k group by i.g having count(*) >= 2
) group by o.k with rollup having count(*) > 1;
set session rollup_algorithm = 'HASH';
select k, cnt from (
    select o.k, count(*) as cnt from outer_t o where exists (
        select max(i.k) from inner_t i where i.k < o.k group by i.g having count(*) >= 2
    ) group by o.k with rollup
) d order by k;
set session rollup_algorithm = default;

-- An implicit group survives zero matches unless HAVING removes it.
select o.k from outer_t o where exists (
    select count(*) from inner_t i where i.k < o.k having count(*) = 0
) order by o.k;
select o.k from outer_t o where exists (
    select count(*) from inner_t i where i.k < o.k
) order by o.k;
select o.k from outer_t o where exists (
    select max(i.k) from inner_t i where i.k + o.k > 5 having max(i.k) >= 3 and count(*) >= 2
) order by o.k;

create table outer_keys(id int, k int, bucket int);
create table inner_rows(k int, g int, bucket int);
insert into outer_keys values (1,null,null),(2,1,null),(3,2,null),(4,3,null),(5,3,null),(6,3,7),(7,4,7),(8,4,8),(9,5,7);
insert into inner_rows values (1,null,null),(2,null,null),(1,10,7),(2,10,7),(3,20,7),(4,20,7),(1,10,8),(2,20,8);

-- Duplicate caller tuples, a NULL-safe key match and a NULL group key.
select o.id from outer_keys o where exists (
    select max(i.k) from inner_rows i where i.bucket <=> o.bucket and i.k < o.k + 1 group by i.g having sum(i.k) >= 3
) order by o.id;
select o.id from outer_keys o where o.id = 1 or (o.id <> 9 and not exists (
    select max(i.k) from inner_rows i where i.bucket <=> o.bucket and i.k < o.k + 1 group by i.g having sum(i.k) >= 3
)) order by o.id;
select case when exists (
    select max(i.k) from inner_rows i where i.bucket <=> o.bucket and i.k < o.k + 1 group by i.g having sum(i.k) >= 3
) then o.id else -o.id end as observed from outer_keys o order by o.id;

-- LIMIT/OFFSET counts SQL groups after HAVING.
select o.id from outer_keys o where exists (
    select max(i.k) from inner_rows i where i.bucket <=> o.bucket and i.k < o.k group by i.g limit 0
) order by o.id;
select o.id from outer_keys o where exists (
    select max(i.k) from inner_rows i where i.bucket <=> o.bucket and i.k < o.k group by i.g limit 1
) order by o.id;
select o.id from outer_keys o where exists (
    select max(i.k) from inner_rows i where i.bucket <=> o.bucket and i.k < o.k group by i.g limit 1 offset 1
) order by o.id;
select o.id from outer_keys o where exists (
    select max(i.k) from inner_rows i where i.bucket <=> o.bucket and i.k < o.k group by i.g having count(*) >= 2 limit 1 offset 1
) order by o.id;

-- Pure null-safe equality can use the set-based path, including NULL keys.
select o.id from outer_keys o where exists (
    select max(i.k) from inner_rows i where i.bucket <=> o.bucket group by i.g having count(*) >= 2
) order by o.id;

-- The JSON numbers compare equal to TRUE but have distinct JSON grouping keys.
create table outer_bool(k bool);
create table inner_json(k json, g int);
insert into outer_bool values (true);
insert into inner_json values ('1',10),('2',10);
select sum(cast(i.k = o.k as signed)) as matches from inner_json i cross join outer_bool o;
select count(*) as matches from outer_bool o where exists (
    select count(*) from inner_json i where i.k = o.k group by i.g having count(*) >= 2
);
select sum(cast(i.k <=> o.k as signed)) as matches from inner_json i cross join outer_bool o;
select count(*) as matches from outer_bool o where exists (
    select count(*) from inner_json i where i.k <=> o.k group by i.g having count(*) >= 2
);

insert into inner_t values (2,1);
select o.k from outer_t o where exists (
    select max(i.k) from inner_t i where i.k = o.k group by i.g having count(*) >= 2
) order by o.k;
select o.k from outer_t o where exists (
    select max(i.k) from inner_t i where i.k + 1 = o.k group by i.g having count(*) >= 2
) order by o.k;
select o.k from outer_t o where exists (
    select max(i.k) from inner_t i where i.k = o.k and i.g = o.k - 1 group by i.g having count(*) >= 2
) order by o.k;

delete from inner_t;
select count(*) as matches from outer_t o where exists (
    select max(i.k) from inner_t i where i.k < o.k group by i.g having count(*) >= 2
);
select count(*) as matches from outer_t o where exists (
    select count(*) from inner_t i where i.k < o.k having count(*) = 0
);
select count(*) as matches from outer_t o where exists (
    select count(*) from inner_t i where i.k < o.k
);

drop database correlated_grouped_exists;
