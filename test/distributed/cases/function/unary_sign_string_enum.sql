-- A unary sign reads the whole number of an ENUM ordinal, a SET bitmap or a string (#35496).
drop database if exists unary_sign_string_enum;
create database unary_sign_string_enum;
use unary_sign_string_enum;

create table en (id int primary key, e enum('m1','m2','m3','m4','m5','m6','m7','m8','m9','m10','m11','m12','m13','m14','m15','m16','m17','m18','m19','m20','m21','m22','m23','m24','m25','m26','m27','m28','m29','m30','m31','m32','m33','m34','m35','m36','m37','m38','m39','m40','m41','m42','m43','m44','m45','m46','m47','m48','m49','m50','m51','m52','m53','m54','m55','m56','m57','m58','m59','m60','m61','m62','m63','m64','m65','m66','m67','m68','m69','m70','m71','m72','m73','m74','m75','m76','m77','m78','m79','m80','m81','m82','m83','m84','m85','m86','m87','m88','m89','m90','m91','m92','m93','m94','m95','m96','m97','m98','m99','m100','m101','m102','m103','m104','m105','m106','m107','m108','m109','m110','m111','m112','m113','m114','m115','m116','m117','m118','m119','m120','m121','m122','m123','m124','m125','m126','m127','m128','m129','m130','m131','m132','m133','m134','m135','m136','m137','m138','m139','m140','m141','m142','m143','m144','m145','m146','m147','m148','m149','m150','m151','m152','m153','m154','m155','m156','m157','m158','m159','m160','m161','m162','m163','m164','m165','m166','m167','m168','m169','m170','m171','m172','m173','m174','m175','m176','m177','m178','m179','m180','m181','m182','m183','m184','m185','m186','m187','m188','m189','m190','m191','m192','m193','m194','m195','m196','m197','m198','m199','m200','m201','m202','m203','m204','m205','m206','m207','m208','m209','m210','m211','m212','m213','m214','m215','m216','m217','m218','m219','m220','m221','m222','m223','m224','m225','m226','m227','m228','m229','m230','m231','m232','m233','m234','m235','m236','m237','m238','m239','m240','m241','m242','m243','m244','m245','m246','m247','m248','m249','m250','m251','m252','m253','m254','m255','m256','m257','m258','m259','m260','m261','m262','m263','m264','m265','m266','m267','m268','m269','m270','m271','m272','m273','m274','m275','m276','m277','m278','m279','m280','m281','m282','m283','m284','m285','m286','m287','m288','m289','m290','m291','m292','m293','m294','m295','m296','m297','m298','m299','m300'));
insert into en values (1, 'm1'), (2, 'm127'), (3, 'm128'), (4, 'm200'), (5, 'm256'), (6, 'm300'), (7, null);
select id, -e, +e, - -e, -e + 0, cast(-e as char) from en order by id;
select id from en where -e < -127 order by id;
select id from en where -e = -200;
select -e as n, count(*) from en group by -e order by n;
select id from en order by -e, id;
select sum(-e), min(-e), max(-e) from en;

create table st (id int primary key, s set('s1','s2','s3','s4','s5','s6','s7','s8','s9','s10','s11','s12','s13','s14','s15','s16','s17','s18','s19','s20','s21','s22','s23','s24','s25','s26','s27','s28','s29','s30','s31','s32','s33','s34','s35','s36','s37','s38','s39','s40','s41','s42','s43','s44','s45','s46','s47','s48','s49','s50','s51','s52','s53','s54','s55','s56','s57','s58','s59','s60','s61','s62','s63','s64'));
insert into st values (1, 's1'), (2, 's8,s1'), (3, 's63'), (4, 's64'), (5, 's64,s1'), (6, ''), (7, null);
select id, -s, +s, - -s from st order by id;

-- TEXT, BLOB, BINARY and VARBINARY read the same number as VARCHAR.
create table tt (id int primary key, v varchar(40), t text, bl blob, vb varbinary(40));
insert into tt values
    (1, '90000000', '90000000', '90000000', '90000000'),
    (2, '-5', '-5', '-5', '-5'),
    (3, '128', '128', '128', '128'),
    (4, '9223372036854775807', '9223372036854775807', '9223372036854775807', '9223372036854775807'),
    (5, null, null, null, null);
select id, -v, -t, -bl, -vb from tt order by id;
select id, +v, +t, +bl, +vb from tt order by id;
select id, - -t, -concat(t, ''), +concat(t, ''), abs(t) from tt order by id;
select -cast('90000000' as binary(8)), +cast('90000000' as binary(8));
select -x'3132', +x'3132', -b'101', +b'101';
select id from tt where -t = -90000000;
select -t as n, count(*) from tt group by -t order by n;
select id from tt order by -t, id;

create table r as select -e a, +e b from en;
create table r2 as select -t a, +t b, -vb c, +vb d from tt;
select table_name, column_name, column_type from information_schema.columns
where table_schema = 'unary_sign_string_enum' and table_name in ('r', 'r2') order by table_name, ordinal_position;

prepare s1 from 'select id, -e + ?, -concat(?, \'\') from en where -e < ? order by id';
set @zero = 0, @text = '90000000', @bound = -199;
execute s1 using @zero, @text, @bound;
deallocate prepare s1;

-- A string that is not an integer fails as it does for VARCHAR (#30730).
insert into tt values (6, '1.5', '1.5', '1.5', '1.5'), (7, 'abc', 'abc', 'abc', 'abc'), (8, '', '', '', '');
select -v from tt where id = 6;
select -t from tt where id = 6;
select +t from tt where id = 7;
select -t from tt where id = 8;
select +bl from tt where id = 8;

-- Stored expressions keep the binding that existing catalogs have (#35530).
create table g (id int primary key, e enum('1', '9'), t text,
    d int default (-e),
    ge int generated always as (-e) stored,
    gt int generated always as (-t) stored,
    check (-e < 0), check (+t >= 0));
insert into g (id, e, t) values (1, '9', '100');
select * from g;
insert into g (id, e, t) values (2, '9', '200');
create table p (id int, e enum('1', '9')) partition by list (-e) (partition p0 values in (-1), partition p1 values in (-2));
insert into p values (1, '1'), (2, '9');
select id, -e from p where -e = -2;

drop database unary_sign_string_enum;
