-- information_schema.SCHEMATA reports the charset and collation declared by CREATE DATABASE.
drop database if exists schemata_coll_default;
drop database if exists schemata_coll_ci;
drop database if exists schemata_coll_bin;
drop database if exists schemata_coll_dollar;
drop database if exists schemata_coll_charset;
drop database if exists schemata_coll_charset_only;
drop database if exists schemata_coll_charset_pair;
drop database if exists schemata_coll_intro;
drop database if exists schemata_coll_dump;
drop database if exists schemata_coll_comment;
drop database if exists schemata_coll_comment_only;
drop database if exists schemata_coll_slash;
drop database if exists schemata_coll_dump_nested;
drop database if exists schemata_coll_dump_hash;
drop database if exists schemata_coll_binary;
drop database if exists schemata_coll_utf8;
drop database if exists schemata_coll_mismatch;
drop database if exists schemata_coll_pad;
drop database if exists schemata_coll_suffix;
drop database if exists schemata_coll_unsupported;
drop database if exists `collate`;
create database schemata_coll_default;
create database schemata_coll_ci default character set utf8mb4 collate utf8mb4_general_ci;
create database schemata_coll_bin collate = 'UTF8MB4_BIN';
create database schemata_coll_dollar collate $$utf8mb4_bin$$;
create database schemata_coll_charset default charset = utf8;
create database schemata_coll_charset_only char set utf8;
create database schemata_coll_charset_pair char set utf8 collate utf8mb4_bin;
create database schemata_coll_intro collate _utf8mb4'utf8mb4_bin';
create database schemata_coll_dump /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci */;
create database schemata_coll_comment /* COLLATE utf8mb4_bin */ COLLATE utf8mb4_unicode_ci;
create database schemata_coll_comment_only /* COLLATE utf8mb4_bin */;
create database schemata_coll_slash // COLLATE utf8mb4_bin
  CHARACTER SET utf8mb4;
create database schemata_coll_dump_nested /*!40100 /* COLLATE utf8mb4_bin */ CHARSET utf8mb4 */;
create database schemata_coll_dump_hash /*!40100 # COLLATE utf8mb4_bin
  CHARACTER SET utf8 */;
create database schemata_coll_binary character set binary;
create database schemata_coll_utf8 collate utf8mb3_bin;
create database schemata_coll_mismatch charset utf8 collate utf8mb4_bin;
create database schemata_coll_pad collate ' utf8mb4_bin ';
create database schemata_coll_suffix collate 'utf8mb4_bin-extra';
create database schemata_coll_unsupported charset latin1;
create database `collate` charset utf8mb4;
select schema_name, default_character_set_name, default_collation_name
from information_schema.schemata
where schema_name in ('schemata_coll_default', 'schemata_coll_ci', 'schemata_coll_bin', 'schemata_coll_dollar', 'schemata_coll_charset', 'schemata_coll_charset_only', 'schemata_coll_charset_pair', 'schemata_coll_intro',
'schemata_coll_dump', 'schemata_coll_comment', 'schemata_coll_comment_only', 'schemata_coll_slash', 'schemata_coll_dump_hash', 'schemata_coll_dump_nested', 'schemata_coll_binary', 'schemata_coll_utf8', 'schemata_coll_mismatch', 'schemata_coll_pad', 'schemata_coll_suffix',
'schemata_coll_unsupported', 'collate')
order by schema_name;
select default_collation_name from information_schema.schemata where schema_name = 'mo_catalog';
show create database schemata_coll_bin;
show create database schemata_coll_dollar;
show create database schemata_coll_comment;
desc information_schema.schemata;
drop database schemata_coll_default;
drop database schemata_coll_ci;
drop database schemata_coll_bin;
drop database schemata_coll_dollar;
drop database schemata_coll_charset;
drop database schemata_coll_charset_only;
drop database schemata_coll_charset_pair;
drop database schemata_coll_intro;
drop database schemata_coll_dump;
drop database schemata_coll_comment;
drop database schemata_coll_comment_only;
drop database schemata_coll_slash;
drop database schemata_coll_dump_nested;
drop database schemata_coll_dump_hash;
drop database schemata_coll_binary;
drop database schemata_coll_utf8;
drop database schemata_coll_mismatch;
drop database schemata_coll_pad;
drop database schemata_coll_suffix;
drop database schemata_coll_unsupported;
drop database `collate`;
