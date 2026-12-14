-- Issue #33465: the hidden secondary-index PK payload must preserve the
-- ENUM domain during ALTER backfill and subsequent index maintenance.
drop database if exists enum_alter_index_backfill;
create database enum_alter_index_backfill;
use enum_alter_index_backfill;

create table enum_pk (
  pk enum('p1','p2','p3') primary key,
  tag varchar(8)
);
insert into enum_pk values ('p1','k'),('p2','k');
alter table enum_pk add key ix(tag);
select pk from enum_pk force index(ix) where tag='k' order by pk;
insert into enum_pk values ('p3','k');
select pk from enum_pk force index(ix) where tag='k' order by pk;

-- Issue #33311: a serialized composite index added after rows already
-- exist must decode the same ENUM ordinals as an inline index.
create table enum_composite (
  id int primary key,
  tag varchar(8),
  e enum('x','y'),
  key ix(tag,e)
);
insert into enum_composite values
  (1,'k','x'),(2,'k','y'),(3,'k2','x'),(4,'k',null);
select group_concat(id order by id) from enum_composite force index(ix)
  where tag='k' and e in ('x','y');
alter table enum_composite drop index ix;
alter table enum_composite add key ix(tag,e);
select group_concat(id order by id) from enum_composite force index(ix)
  where tag='k' and e in ('x','y');
select group_concat(id order by id) from enum_composite use index()
  where tag='k' and e in ('x','y');

drop database enum_alter_index_backfill;
