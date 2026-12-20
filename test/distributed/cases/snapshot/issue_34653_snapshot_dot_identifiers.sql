drop snapshot if exists issue_34653_dot_table;
drop snapshot if exists issue_34653_dot_db;
drop database if exists issue_34653_db;
drop database if exists `issue.34653.db`;

create database issue_34653_db;
create table issue_34653_db.`table.dot` (id int primary key);
create snapshot issue_34653_dot_table for table issue_34653_db `table.dot`;
drop snapshot issue_34653_dot_table;
drop database issue_34653_db;

create database `issue.34653.db`;
create table `issue.34653.db`.t (id int primary key);
create snapshot issue_34653_dot_db for table `issue.34653.db` t;
drop snapshot issue_34653_dot_db;
drop database `issue.34653.db`;
