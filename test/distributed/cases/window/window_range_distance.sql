-- @suite
-- @case
-- @desc: #36396 discrete RANGE uses distance before key-width coercion
-- @label:bvt
drop database if exists window_range_distance;
create database window_range_distance;
use window_range_distance;
create table t(id int primary key, k int, d decimal(6,2), z decimal(65,2), u tinyint unsigned, s smallint unsigned, i int unsigned);
insert into t values (1,1,-0.01,-0.01,0,0,0),(2,2,0,0,1,1,1),(3,2,0,0,1,1,1),(4,3,0.01,0.01,255,65535,4294967295);

-- A sub-unit cap keeps peers. A positive minimum excludes the whole peer group.
select id,
count(*) over (order by k range 0.75 preceding) as cap_k,
count(*) over (order by k desc range between 0.25 following and unbounded following) as min_k,
count(*) over (order by d desc range between current row and 0.009 following) as cap_d,
count(*) over (order by z range between unbounded preceding and 0.0001 preceding) as min_z
from t order by id;

-- Distances just beyond each physical width. Clamping to the maximum would include an endpoint.
select id,
count(*) over (order by u range 256 preceding) as cap_u,
count(*) over (order by s desc range 65536 preceding) as cap_s,
count(*) over (order by i range between 4294967296 following and unbounded following) as min_i,
count(*) over (order by u range between 255.01 following and unbounded following) as min_u
from t order by id;

-- A single prepared handle crosses exact thresholds, errors and recovers.
prepare dist from 'select id, count(*) over (order by d range ? preceding) as cap_d, count(*) over (order by u range between ? following and unbounded following) as min_u from t order by id';
set @d = 0.00999999999999999999;
set @u = 0.25;
execute dist using @d, @u;
set @d = 0.01;
set @u = 256;
execute dist using @d, @u;
set @d = 0.01;
set @u = -0.01;
execute dist using @d, @u;
set @d = null;
set @u = 0;
execute dist using @d, @u;
set @d = 0;
set @u = 0;
execute dist using @d, @u;
set @d = '0.00999999999999999999';
set @u = '0.25';
execute dist using @d, @u;
set @d = '0.01';
set @u = '256';
execute dist using @d, @u;
deallocate prepare dist;

-- A positive distance below one cent excludes peers only at the minimum edge.
prepare tiny from 'select id, count(*) over (order by d range ? preceding) as cap_d, count(*) over (order by d range between ? following and unbounded following) as min_d from t order by id';
set @tiny = 1e-66;
execute tiny using @tiny, @tiny;
set @tiny = 1e-67;
execute tiny using @tiny, @tiny;
set @near = concat('0.00', repeat('9', 77));
set @tiny = '1e-77';
execute tiny using @near, @tiny;
deallocate prepare tiny;

-- Floating scaling must preserve both exact DECIMAL endpoints.
create table exact_edges(id int primary key, p decimal(22,20), f decimal(22,20));
insert into exact_edges values (1,0,0),(2,12.125,11.875);
select id, count(*) over (order by p range 12.125e0 preceding) as cap_p, count(*) over (order by f range between 11.875e0 following and unbounded following) as min_f from exact_edges order by id;
-- BIT limits the stored key width. RANGE distances are numeric, including text markers.
create table bit_keys(id int primary key, k bit(8));
insert into bit_keys values (1,100),(2,101),(3,101),(4,102);
select id, count(*) over (order by k range 256 preceding) as cap_k, count(*) over (order by k range between 0.25 following and unbounded following) as min_k from bit_keys order by id;
prepare bit_dist from 'select id, count(*) over (order by k range ? preceding) as cap_k, count(*) over (order by k range between ? following and unbounded following) as min_k from bit_keys order by id';
set @lo = '0';
set @hi = '0.25';
execute bit_dist using @lo, @hi;
set @lo = '1';
set @hi = '0';
execute bit_dist using @lo, @hi;
deallocate prepare bit_dist;
drop database window_range_distance;
