-- A derived table whose outer reference sits in a subquery of its own (an
-- EXISTS or IN) gives the same rows as the query without the derived table.
-- Each derived query is followed by its form without the derived table.
DROP DATABASE IF EXISTS derived_nested_correlation;
CREATE DATABASE derived_nested_correlation;
USE derived_nested_correlation;
CREATE TABLE node (id INT PRIMARY KEY, grp INT, w INT);
CREATE TABLE link (src INT, dst INT, kind VARCHAR(8));
INSERT INTO node VALUES (1,1,10),(2,1,20),(3,2,30),(4,2,NULL),(5,NULL,50);
INSERT INTO link VALUES (1,2,'a'),(2,3,'a'),(3,1,'b'),(4,1,'a'),(1,3,'b'),(NULL,2,'a'),(5,NULL,'b'),(2,2,'a');
-- exists-scalar
select o.id, (select count(*) from (select a.id from node a where exists (select 1 from link r where r.dst = o.id and r.src = a.id)) g) c from node o order by o.id;
select o.id, (select count(*) from node a where exists (select 1 from link r where r.dst = o.id and r.src = a.id)) c from node o order by o.id;
-- in-scalar
select o.id, (select count(*) from (select a.id from node a where a.id in (select r.src from link r where r.dst = o.id)) g) c from node o order by o.id;
select o.id, (select count(*) from node a where a.id in (select r.src from link r where r.dst = o.id)) c from node o order by o.id;
-- notexists-scalar
select o.id, (select count(*) from (select a.id from node a where not exists (select 1 from link r where r.dst = o.id and r.src = a.id)) g) c from node o order by o.id;
select o.id, (select count(*) from node a where not exists (select 1 from link r where r.dst = o.id and r.src = a.id)) c from node o order by o.id;
-- notin-scalar
select o.id, (select count(*) from (select a.id from node a where a.id not in (select r.src from link r where r.dst = o.id)) g) c from node o order by o.id;
select o.id, (select count(*) from node a where a.id not in (select r.src from link r where r.dst = o.id)) c from node o order by o.id;
-- scalar-in-derived
select o.id, (select sum(g.w) from (select a.w from node a where a.grp = (select max(b.grp) from node b where b.id = o.id)) g) c from node o order by o.id;
select o.id, (select sum(a.w) from node a where a.grp = (select max(b.grp) from node b where b.id = o.id)) c from node o order by o.id;
-- two-levels
select o.id, (select count(*) from (select a.id from node a where exists (select 1 from link r where r.src = a.id and exists (select 1 from link s where s.src = r.dst and s.dst = o.id))) g) c from node o order by o.id;
select o.id, (select count(*) from node a where exists (select 1 from link r where r.src = a.id and exists (select 1 from link s where s.src = r.dst and s.dst = o.id))) c from node o order by o.id;
-- outer-exists
select o.id from node o where exists (select 1 from (select a.id from node a where exists (select 1 from link r where r.dst = o.id and r.src = a.id)) g) order by o.id;
select o.id from node o where exists (select 1 from node a where exists (select 1 from link r where r.dst = o.id and r.src = a.id)) order by o.id;
-- outer-in
select o.id from node o where o.grp in (select g.grp from (select a.grp from node a where exists (select 1 from link r where r.dst = o.id and r.src = a.id)) g) order by o.id;
select o.id from node o where o.grp in (select a.grp from node a where exists (select 1 from link r where r.dst = o.id and r.src = a.id)) order by o.id;
-- #36608: IN projects the outer column directly or through the derived table.
select s.id as sid, t.id as tid from node s cross join node t where s.id in (select t.grp from (select 7 as id) d) order by sid, tid;
select s.id as sid, t.id as tid from node s cross join node t where s.id in (select x from (select t.grp as x) d) order by sid, tid;
-- Repeating the projected NULL yields UNKNOWN. An empty input always yields FALSE.
select t.id, 1 in (select t.grp from (select 7 as id union all select 8) d) as repeated,
    1 in (select t.grp from (select 7 as id where false) d) as empty_input,
    t.id not in (select t.grp + d.i from (select 0 as i union all select 1) d) as mixed_not_in
from node t order by t.id;
-- The comparison keeps the ENUM collation on either side.
create table colors (id int primary key, label enum('Red','Blue') collate utf8mb4_general_ci, txt varchar(8), shade enum('Red','Blue') collate utf8mb4_unicode_ci);
insert into colors values (1,'Red','RED','Red'),(2,'Blue','BLUE','Blue'),(3,NULL,NULL,NULL),(4,'Red','BLUE','Blue');
select t.id, 'RED' in (select t.label from (select 7) d) as by_label,
    t.label in (select t.txt from (select 7) d) as by_text,
    'BLUE' in (select t.shade from (select 7) d) as by_shade,
    'BLUE' < any (select t.label from (select 7) d) as before_label
from colors t order by t.id;
-- Two uses of the same outer column must share a compatible capture.
select t.id, (select t.txt in (select t.label from (select 7) d) and t.txt is not null) as capture_match from colors t order by t.id;
-- derived-agg
select o.id, (select max(g.n) from (select a.grp, count(*) n from node a where exists (select 1 from link r where r.dst = o.id and r.src = a.id) group by a.grp) g) c from node o order by o.id;
select o.id, (select max(n) from (select a.grp, count(*) n from node a where exists (select 1 from link r where r.dst = o.id and r.src = a.id) group by a.grp) x) c from node o order by o.id;
-- derived-limit
select o.id, (select count(*) from (select a.id from node a where exists (select 1 from link r where r.dst = o.id and r.src = a.id) order by a.id limit 1) g) c from node o order by o.id;
select o.id, (select count(*) from node a where exists (select 1 from link r where r.dst = o.id and r.src = a.id) and a.id = (select min(a2.id) from node a2 where exists (select 1 from link r2 where r2.dst = o.id and r2.src = a2.id))) c from node o order by o.id;
-- derived-join
select o.id, (select count(*) from (select a.id from node a join link l on l.src = a.id where exists (select 1 from link r where r.dst = o.id and r.src = l.dst)) g) c from node o order by o.id;
select o.id, (select count(*) from node a join link l on l.src = a.id where exists (select 1 from link r where r.dst = o.id and r.src = l.dst)) c from node o order by o.id;
-- projected-exists
select o.id, (select sum(g.e) from (select a.id, exists (select 1 from link r where r.dst = o.id and r.src = a.id) e from node a) g) c from node o order by o.id;
select o.id, (select sum(exists (select 1 from link r where r.dst = o.id and r.src = a.id)) from node a) c from node o order by o.id;
-- nested-derived
select o.id, (select count(*) from (select h.id from (select a.id from node a where exists (select 1 from link r where r.dst = o.id and r.src = a.id)) h) g) c from node o order by o.id;
select o.id, (select count(*) from node a where exists (select 1 from link r where r.dst = o.id and r.src = a.id)) c from node o order by o.id;
-- mixed-direct
select o.id, (select count(*) from (select a.id from node a where a.grp = o.grp and exists (select 1 from link r where r.dst = o.id and r.src = a.id)) g) c from node o order by o.id;
select o.id, (select count(*) from node a where a.grp = o.grp and exists (select 1 from link r where r.dst = o.id and r.src = a.id)) c from node o order by o.id;
-- grand-ancestor
select o.id, (select (select count(*) from (select a.id from node a where exists (select 1 from link r where r.dst = o.id and r.src = a.id and r.src <> p.id)) g) from node p where p.id = o.id) c from node o order by o.id;
select o.id, (select (select count(*) from node a where exists (select 1 from link r where r.dst = o.id and r.src = a.id and r.src <> p.id)) from node p where p.id = o.id) c from node o order by o.id;
-- derived-in-join
select o.id, (select count(*) from node b join (select a.id from node a where exists (select 1 from link r where r.dst = o.id and r.src = a.id)) g on g.id = b.id) c from node o order by o.id;
select o.id, (select count(*) from node b where exists (select 1 from link r where r.dst = o.id and r.src = b.id)) c from node o order by o.id;
-- union-derived
select o.id, (select count(*) from (select a.id from node a where exists (select 1 from link r where r.dst = o.id and r.src = a.id) union all select a.id from node a where a.id = o.id) g) c from node o order by o.id;
select o.id, (select count(*) from node a where exists (select 1 from link r where r.dst = o.id and r.src = a.id)) + (select count(*) from node a where a.id = o.id) c from node o order by o.id;
-- derived-where-ref
select o.id, (select count(*) from (select a.id, a.grp from node a where exists (select 1 from link r where r.dst = o.id and r.src = a.id)) g where g.grp = o.grp) c from node o order by o.id;
select o.id, (select count(*) from node a where a.grp = o.grp and exists (select 1 from link r where r.dst = o.id and r.src = a.id)) c from node o order by o.id;
-- An outer GROUP BY key binds to the outer block's group columns.
-- outer-group-in
select o.grp, (select count(*) from (select a.id from node a where a.grp in (select r.grp from node r where r.grp = o.grp)) g) c from node o group by o.grp order by o.grp;
select o.grp, (select count(*) from node a where a.grp in (select r.grp from node r where r.grp = o.grp)) c from node o group by o.grp order by o.grp;
-- outer-group-exists
select o.grp, (select count(*) from (select a.id from node a where exists (select 1 from link r where r.dst = o.grp and r.src = a.id)) g) c from node o group by o.grp order by o.grp;
select o.grp, (select count(*) from node a where exists (select 1 from link r where r.dst = o.grp and r.src = a.id)) c from node o group by o.grp order by o.grp;
-- outer-group-direct-limit
select o.grp, (select count(*) from (select a.id from node a where a.grp = o.grp order by a.id limit 1) g) c from node o group by o.grp order by o.grp;
select o.grp, (select least(count(*), 1) from node a where a.grp = o.grp) c from node o group by o.grp order by o.grp;
-- A FROM sibling stays out of reach of the derived table's subquery (no LATERAL).
SELECT o.id, g.id FROM node o, (SELECT a.id FROM node a WHERE EXISTS (SELECT 1 FROM link r WHERE r.dst = o.id AND r.src = a.id)) g;
-- The same shape in a fixed-length GRAPH_TABLE pattern.
CREATE TABLE gnode (id BIGINT PRIMARY KEY, name VARCHAR(8));
CREATE TABLE glink (id INT PRIMARY KEY, src BIGINT, dst BIGINT);
INSERT INTO gnode VALUES (1,'a'),(2,'b'),(3,'c');
INSERT INTO glink VALUES (1,1,2),(2,2,1),(3,2,3),(4,3,3);
CREATE PROPERTY GRAPH net VERTEX TABLES (gnode AS node KEY (id) LABEL node PROPERTIES (id, name)) EDGE TABLES (glink AS link KEY (id) SOURCE KEY (src) REFERENCES node (id) DESTINATION KEY (dst) REFERENCES node (id) LABEL link NO PROPERTIES);
SELECT o.id, (SELECT COUNT(*) FROM GRAPH_TABLE(net MATCH (a WHERE EXISTS (SELECT 1 FROM glink r WHERE r.dst = o.id AND r.src = a.id))-[IS link]->{1,1}(b) COLUMNS (a.id AS a)) g) c FROM gnode o ORDER BY o.id;
SELECT o.id, (SELECT COUNT(*) FROM glink l WHERE EXISTS (SELECT 1 FROM glink r WHERE r.dst = o.id AND r.src = l.src)) c FROM gnode o ORDER BY o.id;
SELECT o.id, (SELECT COUNT(*) FROM GRAPH_TABLE(net MATCH (a WHERE a.id IN (SELECT src FROM glink r WHERE r.dst = o.id))-[IS link]->{1,1}(b) COLUMNS (a.id AS a)) g) c FROM gnode o ORDER BY o.id;
SELECT o.id, (SELECT COUNT(*) FROM glink l WHERE l.src IN (SELECT src FROM glink r WHERE r.dst = o.id)) c FROM gnode o ORDER BY o.id;
DROP PROPERTY GRAPH net;
DROP DATABASE derived_nested_correlation;
