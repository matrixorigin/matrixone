drop database if exists hnsw_near_zero;
create database hnsw_near_zero;
use hnsw_near_zero;
set experimental_hnsw_index = 1;

-- #36287: all three keys are candidates. The negative dot product must retain its sign.
create table ip(id bigint primary key, v vecf32(2));
insert into ip values (1,'[0.00000001490116119384765625,1]'),(2,'[-0.00000001490116119384765625,1]'),(3,'[0,1]');
create index i_ip using hnsw on ip(v) op_type 'vector_ip_ops';
-- @regex("Vector Index Scan on i_ip", true)
explain select id, inner_product(v,'[1,0]') as d from ip order by d limit 3 by rank with option 'mode=auto';
select id, inner_product(v,'[1,0]') as d from ip order by d limit 3 by rank with option 'mode=auto';
select id from (select id, inner_product(v,'[1,0]') as d from ip order by d limit 3 by rank with option 'mode=auto') a where d < 0;
select id from (select id, inner_product(v,'[1,0]') as d from ip order by d limit 3 by rank with option 'mode=force') a where d < 0;

-- Float64 ranking must expose the same rounded scores as scalar inner_product.
create table ip64(id bigint primary key, v vecf64(2));
insert into ip64 values (1,'[1.00000001,0]'),(2,'[1e-50,0]'),(3,'[0,0]');
create index i_ip64 using hnsw on ip64(v) op_type 'vector_ip_ops' quantization 'float64';
select id from (select id, inner_product(v,'[1,0]') as d from ip64 order by d limit 1 by rank with option 'mode=auto') a where d < -1;
select id from (select id, inner_product(v,'[1,0]') as d from ip64 order by d limit 1 by rank with option 'mode=force') a where d < -1;
select id from (select id, inner_product(v,'[1,0]') as d from ip64 order by d limit 3 by rank with option 'mode=auto') a where d < 0;
select id from (select id, inner_product(v,'[1,0]') as d from ip64 order by d limit 3 by rank with option 'mode=force') a where d < 0;

create table ipblocks(id bigint primary key, v vecf64(16));
insert into ipblocks values (-1,'[1,0,0,0,0,0,0,0,-1e-17,-1,1e-17,0,0,0,0,0]');
create index i_ipblocks using hnsw on ipblocks(v) op_type 'vector_ip_ops' quantization 'float64';
select id from (select id, inner_product(v,'[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]') as d from ipblocks order by d limit 1 by rank with option 'mode=auto') a where d < 0;
select id from (select id, inner_product(v,'[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]') as d from ipblocks order by d limit 1 by rank with option 'mode=auto') a where d = 0;
select id from (select id, inner_product(v,'[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]') as d from ipblocks order by d limit 1 by rank with option 'mode=force') a where d < 0;
select id from (select id, inner_product(v,'[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]') as d from ipblocks order by d limit 1 by rank with option 'mode=force') a where d = 0;

-- Cancellation depends on the active CPU kernel. Compare both predicates on the same host.
create table ipreduce(id bigint primary key, v vecf64(32));
insert into ipreduce values (-1,'[1,-1.3877787807814457e-17,0,0,-1,1.3877787807814457e-17,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]');
create index i_ipreduce using hnsw on ipreduce(v) op_type 'vector_ip_ops' quantization 'float64';
select a.id from (select id, inner_product(v,'[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]') as d from ipreduce order by d limit 1 by rank with option 'mode=auto') a join (select id, inner_product(v,'[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]') as d from ipreduce order by d limit 1 by rank with option 'mode=force') b on a.id = b.id where (a.d < 0) = (b.d < 0) and (a.d = 0) = (b.d = 0);

-- Native integer dot products must keep exact zeros through ranking and outer filters.
create table intip(id bigint primary key, v vecint8(3));
insert into intip values (1,'[1,0,0]'),(2,'[-1,0,0]'),(3,'[3,11,-14]');
create index i_intip using hnsw on intip(v) op_type 'vector_ip_ops';
-- @regex("Vector Index Scan on i_intip", true)
explain select id, inner_product(v,'[1,1,1]') as d from intip order by d limit 3 by rank with option 'mode=auto';
select id, inner_product(v,'[1,1,1]') as d from intip order by d limit 3 by rank with option 'mode=auto';
select id, inner_product(v,'[1,1,1]') as d from intip order by d limit 3 by rank with option 'mode=force';
select id from (select id, inner_product(v,'[1,1,1]') as d from intip order by d limit 3 by rank with option 'mode=auto') a where d < 0;
select id from (select id, inner_product(v,'[1,1,1]') as d from intip order by d limit 3 by rank with option 'mode=force') a where d < 0;
select id from (select id, inner_product(v,'[1,1,1]') as d from intip order by d limit 3 by rank with option 'mode=auto') a where d = 0;
select id from (select id, inner_product(v,'[1,1,1]') as d from intip order by d limit 3 by rank with option 'mode=force') a where d = 0;

-- #36288: a positive distance can have a square below the float32 range.
create table eu(id bigint primary key, v vecf64(2));
insert into eu values (1,'[1e-24,0]'),(2,'[1e-25,0]'),(3,'[0,0]'),(4,'[1e-20,0]');
create index i_eu using hnsw on eu(v) op_type 'vector_l2_ops' quantization 'float64';
-- @regex("Vector Index Scan on i_eu", true)
explain select id, l2_distance(v,'[0,0]') as d from eu order by d limit 4 by rank with option 'mode=auto';
select id, l2_distance(v,'[0,0]') as d from eu order by d limit 4 by rank with option 'mode=auto';
select id from (select id, l2_distance(v,'[0,0]') as d from eu order by d limit 4 by rank with option 'mode=auto') a where d = 0 order by id;
select id from (select id, l2_distance(v,'[0,0]') as d from eu order by d limit 4 by rank with option 'mode=force') a where d = 0 order by id;

-- Exercise the same filtered top-k with exact membership and iterative graph search.
-- Flush both tables so the planner can derive the exact threshold from their row counts.
select mo_ctl('dn', 'flush', 'hnsw_near_zero.ip');
select mo_ctl('dn', 'flush', 'hnsw_near_zero.eu');
select id from (select id, inner_product(v,'[1,0]') as d from ip where id <= 2 order by d limit 2 by rank with option 'mode=force') a where d < 0;
select id from (select id, l2_distance(v,'[0,0]') as d from eu where id > 1 order by d limit 3 by rank with option 'mode=force') a where d = 0 order by id;
set vector_membership_ratio = 1;
select id from (select id, inner_product(v,'[1,0]') as d from ip where id <= 2 order by d limit 2 by rank with option 'mode=pre') a where d < 0;
select id from (select id, l2_distance(v,'[0,0]') as d from eu where id > 1 order by d limit 3 by rank with option 'mode=pre') a where d = 0 order by id;
set vector_membership_ratio = 0;
select id from (select id, inner_product(v,'[1,0]') as d from ip where id <= 2 order by d limit 2 by rank with option 'mode=iterative') a where d < 0;
select id from (select id, l2_distance(v,'[0,0]') as d from eu where id > 1 order by d limit 3 by rank with option 'mode=iterative') a where d = 0 order by id;

-- The second squared distance overflows float32 but lies outside the search budget.
create table eu_boundary(id bigint primary key, v vecf64(2));
insert into eu_boundary values (1,'[18446743798831640576,0]'),(2,'[18446743798831642624,0]');
create index i_boundary using hnsw on eu_boundary(v) op_type 'vector_l2_ops' quantization 'float64';
select id from eu_boundary where id > 0 order by l2_distance(v,'[0,0]') limit 1 by rank with option 'mode=iterative', 'max_itopk=1';
set vector_membership_ratio = default;

set experimental_hnsw_index = 0;
drop database hnsw_near_zero;
