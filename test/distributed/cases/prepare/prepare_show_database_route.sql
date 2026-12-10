-- #33368: both original handles must follow the replacement database.
-- Reset fixtures from interrupted runs. Dropping the subscriber also removes its databases.
drop publication if exists show_route_pub;
drop account if exists show_route_sub;
drop database if exists show_route_source;
create database show_route_source;
create table show_route_source.pub_t (id int primary key);
create account show_route_sub admin_name 'root' identified by '111';
create publication show_route_pub database show_route_source table pub_t account show_route_sub;
-- @session:id=1&user=show_route_sub:root&password=111
create database show_route_home;
create database show_route_alias;
create table show_route_alias.local_t (id int primary key);
use show_route_home;
prepare p_tables from 'show tables from show_route_alias';
prepare p_status from 'show table status from show_route_alias';
execute p_tables;
-- @ignore:10
execute p_status;
-- @session
-- @session:id=2&user=show_route_sub:root&password=111
drop database show_route_alias;
create database show_route_alias from sys publication show_route_pub;
-- @session
-- @session:id=1&user=show_route_sub:root&password=111
execute p_tables;
-- @ignore:10
execute p_status;
show tables from show_route_alias;
-- @ignore:10
show table status from show_route_alias;
deallocate prepare p_tables;
deallocate prepare p_status;
drop database show_route_alias;
drop database show_route_home;
-- @session
drop publication show_route_pub;
drop account show_route_sub;
drop database show_route_source;
