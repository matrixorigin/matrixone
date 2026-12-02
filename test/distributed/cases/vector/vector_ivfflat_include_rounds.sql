drop database if exists vector_ivfflat_include_rounds;
create database vector_ivfflat_include_rounds;
use vector_ivfflat_include_rounds;

drop table if exists include_rounds_main;
create table include_rounds_main(
    id int primary key,
    embedding vecf32(3),
    title varchar(20),
    category int
);

insert into include_rounds_main values
    (1, "[0,0,0]", "a0", 10),
    (2, "[0,0,1]", "a1", 10),
    (3, "[0,1,0]", "a2", 10),
    (4, "[1,0,0]", "a3", 10),
    (5, "[10,10,10]", "b0", 20),
    (6, "[11,11,11]", "b1", 20),
    (7, "[12,12,12]", "b2", 20),
    (8, "[13,13,13]", "b3", 20);

create index idx_ivf_include_rounds using ivfflat on include_rounds_main(embedding)
lists=2 op_type "vector_l2_ops" include(title, category);

-- With nprobe below lists, include mode must widen past the first probe until
-- it finds enough filtered rows.
set probe_limit = 1;
-- @separator:table
select id, title, category
from include_rounds_main
where category = 20
order by l2_distance(embedding, "[0,0,0]")
limit 2 by rank with option 'mode=include';
set probe_limit = 10;

-- Check that each mode has an IVF search path without binding the test to
-- AP/TP scheduling, runtime filters, hidden-table UUIDs, or row-count statistics.
-- @separator:table
-- @regex("Table Function on ivf_search", true)
explain select id, title, category
from include_rounds_main
where category = 20
order by l2_distance(embedding, "[0,0,0]")
limit 2 by rank with option 'mode=include';

-- @separator:table
-- @regex("Table Function on ivf_search", true)
explain select id, title, category
from include_rounds_main
where category = 20
order by l2_distance(embedding, "[0,0,0]")
limit 2 by rank with option 'mode=post';

-- @separator:table
-- @regex("Table Function on ivf_search", true)
explain select id, title, category
from include_rounds_main
where category = 20
order by l2_distance(embedding, "[0,0,0]")
limit 2 by rank with option 'mode=pre';

-- Compare the final rows after the three execution paths diverge.
-- All three modes should now recover the filtered top-k, but they do so through
-- different plan shapes: include pushes the filter into the index, post over-fetches,
-- and pre uses the extra prefilter join.
-- @separator:table
select id, title, category
from include_rounds_main
where category = 20
order by l2_distance(embedding, "[0,0,0]")
limit 2 by rank with option 'mode=include';

-- Include mode must compensate OFFSET before the final sort window is sliced.
-- @separator:table
select id, title, category
from include_rounds_main
where category = 20
order by l2_distance(embedding, "[0,0,0]")
limit 1 offset 1 by rank with option 'mode=include';

-- @separator:table
select id, title, category
from include_rounds_main
where category = 20
order by l2_distance(embedding, "[0,0,0]")
limit 2 by rank with option 'mode=post';

-- @separator:table
select id, title, category
from include_rounds_main
where category = 20
order by l2_distance(embedding, "[0,0,0]")
limit 2 by rank with option 'mode=pre';

drop table if exists include_rounds_residual;
create table include_rounds_residual(
    id int primary key,
    embedding vecf32(3),
    note varchar(20),
    category int
);

insert into include_rounds_residual values
    (1, "[0,0,1]", "reject", 20),
    (2, "[0,0,2]", "reject", 20),
    (3, "[0,0,3]", "reject", 20),
    (4, "[0,0,4]", "reject", 20),
    (5, "[0,0,5]", "reject", 20),
    (6, "[0,0,6]", "reject", 20),
    (7, "[0,0,7]", "reject", 20),
    (8, "[0,0,8]", "reject", 20),
    (9, "[0,0,9]", "reject", 20),
    (10, "[0,0,10]", "reject", 20),
    (11, "[0,0,11]", "reject", 20),
    (12, "[100,100,100]", "far", 20),
    (13, "[0,0,12]", "target", 20),
    (14, "[0,0,14]", "page-a", 21),
    (15, "[0,0,15]", "page-b", 21),
    (16, NULL, "missing", 22),
    (17, "[1,1,0]", "diagonal", 22);

-- Exact control before the IVF index exists.
select id from include_rounds_residual
where category = 20 and l2_distance(embedding, "[0,0,0]") >= 5
order by l2_distance(embedding, "[0,0,0]") limit 2;

create index idx_ivf_include_residual using ivfflat on include_rounds_residual(embedding)
lists=1 op_type "vector_l2_ops" include(category);

-- Residual filters that are not included in the IVF payload must not cut off
-- the current centroid slice before a closer valid row is seen.
-- @separator:table
select id, note
from include_rounds_residual
where category = 20 and note = "target"
order by l2_distance(embedding, "[0,0,0]")
limit 1 by rank with option 'mode=include';

-- The vector is nullable. IS NOT NULL makes ordinary Top-K eligible for IVF.
-- One list, no distance ties. The nearest entries fail the included predicate.
-- The committed page must contain the qualifying keys, not just have a successful INSERT.
select id from include_rounds_residual
where embedding is not null and category = 20 and l2_distance(embedding, "[0,0,0]") >= 5
order by l2_distance(embedding, "[0,0,0]") limit 2;
-- A previous L2 search has warmed this index. This request uses squared units.
select id from include_rounds_residual
where embedding is not null and category = 20 and l2_distance_sq(embedding, "[0,0,0]") >= 25
order by l2_distance_sq(embedding, "[0,0,0]") limit 2;
-- Compare in the same precision as the SQL L2 result at sqrt(2).
select id from include_rounds_residual
where embedding is not null and l2_distance(embedding, "[0,0,0]") > 1.4 and l2_distance(embedding, "[0,0,0]") <= 1.4142135381698608
order by l2_distance(embedding, "[0,0,0]") limit 1;
-- A NULL entry must not consume the only slot before the qualifying row.
select id from include_rounds_residual
where category = 22 and embedding is not null
order by l2_distance(embedding, "[0,0,0]") limit 1;
create table include_rounds_page(id int);
insert into include_rounds_page select id from include_rounds_residual where embedding is not null and category = 21
order by l2_distance(embedding, "[0,0,0]") limit 2;
insert into include_rounds_page select id from include_rounds_residual
where embedding is not null and category = 20 and l2_distance(embedding, "[0,0,0]") >= 5
order by l2_distance(embedding, "[0,0,0]") limit 2;
-- @session:id=1{
select id from vector_ivfflat_include_rounds.include_rounds_page order by id;
-- @session}
-- Default SQL must qualify the full business domain before limiting it.
create table include_bound_page(id int);
insert into include_bound_page select id from include_rounds_residual where embedding is not null and category in (21,99) order by l2_distance(embedding, "[0,0,0]") limit 2;
prepare bound_page from insert into include_bound_page select id from include_rounds_residual where embedding is not null and category=? order by l2_distance(embedding, "[0,0,0]") limit 2;
set @category=21;
execute bound_page using @category;
deallocate prepare bound_page;
-- @session:id=1{
select id from vector_ivfflat_include_rounds.include_bound_page order by id;
-- @session}
drop table include_rounds_page;
drop table include_rounds_residual;

-- Persist the entries explicitly: vector Top-N leaves its embedding column
-- unmaterialized. A residual string predicate must compact the populated
-- columns without indexing that empty vector.
set @include_rounds_table_id = (
    select rel_id from mo_catalog.mo_tables
    where reldatabase = 'vector_ivfflat_include_rounds' and relname = 'include_rounds_main'
);
set @include_rounds_entries = (
    select index_table_name from mo_catalog.mo_indexes
    where table_id = @include_rounds_table_id
      and name = 'idx_ivf_include_rounds' and algo_table_type = 'entries'
);
-- @regex("OK", true)
select mo_ctl('dn', 'flush', concat('vector_ivfflat_include_rounds.', @include_rounds_entries));

-- @regex("Table Function on ivf_search", true)
explain select id, title, category
from include_rounds_main
where locate('1', title) > 0
order by l2_distance(embedding, "[0,0,0]")
limit 100 by rank with option 'mode=include';

-- @separator:table
select id, title, category
from include_rounds_main
where locate('1', title) > 0
order by l2_distance(embedding, "[0,0,0]")
limit 100 by rank with option 'mode=include';

-- Independent exact-scan control: both paths must return IDs 2 and 6.
-- @separator:table
select id, title, category
from include_rounds_main
where locate('1', title) > 0
order by l2_distance(embedding, "[0,0,0]")
limit 100 by rank with option 'mode=force';

drop table include_rounds_main;
drop database vector_ivfflat_include_rounds;
