-- #33509: the default small-file threshold selects serial execution after
-- IGNORE prescan; the nonzero absolute stream offset still makes U+FEFF data.
-- Do not set max_dop or override the parallel admission threshold in this case.
drop database if exists issue_33509_bom;
create database issue_33509_bom;
use issue_33509_bom;
create table dst(s varchar(32));
load data infile '$resources/load_data/issue_33509_bom_serial_fallback.csv' into table dst fields terminated by ',' lines terminated by '\n' ignore 1 lines parallel 'true' strict 'false';
select hex(s), count(*) from dst group by hex(s) order by hex(s);
drop database issue_33509_bom;
