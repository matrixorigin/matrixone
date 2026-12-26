-- @suit
-- @case
-- @desc:LIKE 单段和多段模式中的反斜杠转义
-- @label:bvt

-- 尾部通配符前连续反斜杠的奇偶数决定是否转义。
select 'path ab\\ here' like '%ab\\\\%' as escaped_backslash;
select 'path ab\\\\ here' like '%ab\\\\\\\\%' as two_escaped_backslashes;
select 'path abX here' like '%ab\\\\%' as missing_backslash;
select 'path ab\\c here' like '%ab\\\\c%' as backslash_before_literal;
select 'discount 50%' like '%50\\%' as literal_percent;
select 'discount 50%more' like '%50\\%' as literal_percent_suffix;
select 'path a_b\\ here' like '%a\\_b\\\\%' as escaped_middle_underscore;
select 'ab\\tail' like 'ab\\\\%' as backslash_prefix;
select 'path ab\\中' like '%ab\\\\_' as backslash_then_one_character;
select '%' like '\\%' as short_escaped_percent, '_' like '\\_' as short_escaped_underscore;
select 'PATH AB\\ HERE' ilike '%ab\\\\%' as ilike_escaped_backslash;
select 'path ab\\ here' not like '%ab\\\\%' as not_like_escaped_backslash;

-- 固定字节转为文本，验证 prepared 参数仍经过文本 LIKE 路径。
prepare like_backslash_stmt from 'select ? like ? as prepared_backslash';
set @like_backslash_value = cast(unhex('706174682061625C2068657265') as char);
set @like_backslash_pattern = cast(unhex('2561625C5C25') as char);
execute like_backslash_stmt using @like_backslash_value, @like_backslash_pattern;
set @like_backslash_value = 'path abX here';
execute like_backslash_stmt using @like_backslash_value, @like_backslash_pattern;
set @like_backslash_value = cast(unhex('706174682061625C5C2068657265') as char);
set @like_backslash_pattern = cast(unhex('2561625C5C5C5C25') as char);
execute like_backslash_stmt using @like_backslash_value, @like_backslash_pattern;
set @like_backslash_value = 'discount 50%';
set @like_backslash_pattern = cast(unhex('2535305C25') as char);
execute like_backslash_stmt using @like_backslash_value, @like_backslash_pattern;
deallocate prepare like_backslash_stmt;
set @like_backslash_value = null;
set @like_backslash_pattern = null;

-- 多段常量模式只应删除包含单个反斜杠且后面有 log 的行。
drop table if exists like_escape_segments;
create table like_escape_segments (id int, s varchar(64));
insert into like_escape_segments values (1, 'a\\b log'), (2, 'a\\\\b log'), (3, 'a\\b'), (4, null), (5, 'a中'), (6, 'a�'), (7, 'aé');
delete from like_escape_segments where s like '%a\\\\b%log%';
-- ILIKE 不应把转义后的 AD 当成“中”(E4 B8 AD) 的完整字符。
delete from like_escape_segments where s ilike unhex('2561255CAD25');
-- 去掉转义符不能把残缺字节 C3 和 A9 合并成 é。
delete from like_escape_segments where s ilike unhex('256125C35CA925');
select id from like_escape_segments order by id;
drop table like_escape_segments;

-- ILIKE 只删除 FF，保留 FE 和合法的替换字符。
drop table if exists like_byte_identity;
create table like_byte_identity (id int primary key, s varbinary(8), t varchar(8) collate utf8mb4_bin);
insert into like_byte_identity values (1, unhex('FF'), unhex('FF')), (2, unhex('FE'), unhex('FE')), (3, unhex('EFBFBD'), unhex('EFBFBD'));
select id from like_byte_identity where t like '�' order by id;
delete from like_byte_identity where s ilike unhex('FF');
select id from like_byte_identity order by id;
drop table like_byte_identity;
