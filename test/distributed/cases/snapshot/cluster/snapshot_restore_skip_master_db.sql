drop snapshot if exists sp01;
drop database if exists test02;
drop database if exists test03;
create database test03;
use test03;

create snapshot sp01 for account;

drop table if exists pri01;
create table pri01(
deptno int unsigned comment '部门编号',
dname varchar(15) comment '部门名称',
loc varchar(50) comment '部门所在位置',
primary key(deptno)
) comment='部门表';

insert into pri01 values (10,'ACCOUNTING','NEW YORK');
insert into pri01 values (20,'RESEARCH','DALLAS');

drop database if exists test02;
create database test02;
use test02;
drop table if exists aff01;
create table aff01(
empno int unsigned auto_increment COMMENT '雇员编号',
ename varchar(15) comment '雇员姓名',
job varchar(10) comment '雇员职位',
mgr int unsigned comment '雇员对应的领导的编号',
hiredate date comment '雇员的雇佣日期',
sal decimal(7,2) comment '雇员的基本工资',
comm decimal(7,2) comment '奖金',
deptno int unsigned comment '所在部门',
primary key(empno),
constraint c1 foreign key (deptno) references test03.pri01(deptno));

insert into aff01 values (7369,'SMITH','CLERK',7902,'1980-12-17',800,NULL,10);

-- The parent does not exist at this restore point. Reject the operation and
-- keep the live foreign key and both tables intact.
restore database test03{snapshot="sp01"};
select deptno from test03.pri01 order by deptno;
select empno, deptno from test02.aff01 order by empno;
delete from test03.pri01 where deptno = 10;
insert into test02.aff01 (empno, deptno) values (7370, 99);

-- A historical parent with different data must also be rejected, even when
-- dropping its post-snapshot key would strand a row in the other database.
drop snapshot sp01;
create table test03.audit_w (v varchar(20));
insert into test03.audit_w values ('before');
create snapshot sp01 for database test03;
update test03.pri01 set dname = 'changed' where deptno = 10;
update test03.audit_w set v = 'changed';
insert into test03.pri01 values (30, 'post_point', 'BOSTON');
insert into test02.aff01 (empno, deptno) values (7370, 30);
restore database test03{snapshot="sp01"};
select deptno, dname from test03.pri01 order by deptno;
select v from test03.audit_w;
select empno, deptno from test02.aff01 order by empno;
select count(*) as orphans from test02.aff01 c left join test03.pri01 p on c.deptno = p.deptno where c.deptno is not null and p.deptno is null;

drop snapshot sp01;
drop database if exists test02;
drop database if exists test03;
