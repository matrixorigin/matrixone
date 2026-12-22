drop database if exists window_distinct_aggregates_29934;
create database window_distinct_aggregates_29934;
use window_distinct_aggregates_29934;

create table frame_values (id int primary key, gid int, tick int, v double);
insert into frame_values values
    (1, 1, 0, null), (2, 1, 0, 2.0), (3, 1, 1, 4.0),
    (4, 1, 3, 4.0), (5, 1, 3, null), (6, 1, 8, -1.0);

-- The six-row issue example, including a duplicate that outlives its first row.
select id,
       count(distinct v) over (partition by gid order by id rows between 2 preceding and current row) as distinct_count,
       sum(distinct v) over (partition by gid order by id rows between 2 preceding and current row) as distinct_sum,
       avg(distinct v) over (partition by gid order by id rows between 2 preceding and current row) as distinct_avg
from frame_values order by id;

insert into frame_values values (7, 2, 0, 4.0), (8, 2, 7, null);

-- Equal ordering keys share a frame, and the second partition has its own values.
select id,
       count(distinct v) over (partition by gid order by tick range between 2 preceding and current row) as distinct_count,
       sum(distinct v) over (partition by gid order by tick range between 2 preceding and current row) as distinct_sum,
       avg(distinct v) over (partition by gid order by tick range between 2 preceding and current row) as distinct_avg
from frame_values order by id;

-- Looking exactly one tick ahead can leave the frame empty.
select id,
       count(distinct v) over (partition by gid order by tick range between 1 following and 1 following) as distinct_count,
       sum(distinct v) over (partition by gid order by tick range between 1 following and 1 following) as distinct_sum,
       avg(distinct v) over (partition by gid order by tick range between 1 following and 1 following) as distinct_avg
from frame_values order by id;

-- Adjacent DECIMAL values above the exact integer range of DOUBLE stay distinct.
-- The same frame also exercises repeated and NULL VARCHAR keys.
with typed_values as (
    select 1 as id, cast(9007199254740992.00 as decimal(20,2)) as d, cast('x' as varchar(8)) as s
    union all select 2, cast(9007199254740993.00 as decimal(20,2)), cast('x' as varchar(8))
    union all select 3, cast(9007199254740993.00 as decimal(20,2)), cast('y' as varchar(8))
    union all select 4, cast(null as decimal(20,2)), cast(null as varchar(8))
    union all select 5, cast(null as decimal(20,2)), cast(null as varchar(8))
)
select id,
       count(distinct d) over (order by id rows between 1 preceding and current row) as decimal_count,
       sum(distinct d) over (order by id rows between 1 preceding and current row) as decimal_sum,
       avg(distinct d) over (order by id rows between 1 preceding and current row) as decimal_avg,
       count(distinct s) over (order by id rows between 1 preceding and current row) as text_count
from typed_values order by id;

drop database window_distinct_aggregates_29934;
select 1;
