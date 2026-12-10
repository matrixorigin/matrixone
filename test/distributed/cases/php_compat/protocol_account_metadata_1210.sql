-- #34278: MySQL 8.0 account DDL names the authentication plugin.
drop user if exists php34278_u1;
create user 'php34278_u1'@'%' identified with caching_sha2_password by 'Php_34278_pw';
select user_name from mo_catalog.mo_user where user_name = 'php34278_u1';
alter user 'php34278_u1'@'%' identified with mysql_native_password by 'Php_34278_pw2';
drop user if exists php34278_u2;
create user 'php34278_u2'@'%' identified with 'sha256_password' by 'Php_34278_pw';
select user_name from mo_catalog.mo_user where user_name like 'php34278_u%' order by user_name;
create user 'php34278_u3'@'%' identified with auth_socket by 'Php_34278_pw';
select count(*) from mo_catalog.mo_user where user_name = 'php34278_u3';
drop user if exists php34278_u1;
drop user if exists php34278_u2;

-- #34280 (SHOW PLUGINS part): MySQL's five columns instead of a column named 1.
show plugins;
show plugins like 'Inno%';
show plugins where Type = 'AUTHENTICATION';
