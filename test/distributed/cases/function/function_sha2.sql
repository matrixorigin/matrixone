select sha2("abc", 0);
select sha2("123", 256);
select sha2("好好学习 天天向上", 224);
select sha2("hello world", 384);
select sha2("sha512", 512);
select sha2("hello world", 66666);
select sha2("+++++-------,./;[p][]", 512);
select sha2(null, 512);
select sha2(null, null);

create table shatwo01 (a text);
insert into shatwo01 values("网络安全"),("database"),(null);
select a,sha2(a,0) from shatwo01;
drop table if exists sha2_wide;
create table sha2_wide (t mediumtext, b mediumblob);
insert into sha2_wide values (concat(repeat('a',65535),'b'),concat(repeat('a',65535),'c'));
select octet_length(t) as bytes_t, sha2(t,256) as hash_t, sha2(b,256) as hash_b from sha2_wide;
drop table sha2_wide;
