drop table if exists partition_expression_literal;
create table partition_expression_literal(id int, doc json)
partition by list (if(doc->>'$.region' = 'east', 1, 2)) (partition east values in (1));
insert into partition_expression_literal values (1, '{"region":"east"}');
alter table partition_expression_literal add partition (partition west values in (2));
insert into partition_expression_literal values (2, '{"region":"west"}');
alter table partition_expression_literal drop partition east;
select id from partition_expression_literal order by id;
drop table partition_expression_literal;
