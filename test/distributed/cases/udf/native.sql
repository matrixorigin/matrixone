-- CREATE FUNCTION ... LANGUAGE C: C source the CN compiles. LANGUAGE LIB
-- loads a library from the CN's [xcall] c-lib-dir, a node-local directory, so
-- its cases are unit tests (pkg/udf/native); here only its refusal without
-- c-lib-dir. mo-tester strips leading blanks from continuation lines, so
-- multi-line bodies are written with \n escapes.
drop database if exists udf_native;
create database udf_native;
use udf_native;

-- SCALAR, RETURNS NULL ON NULL INPUT: the handler takes values only, and a
-- row with a NULL argument is NULL without a call.
create function c_add(a bigint, b bigint) returns bigint language c as 'int64_t add(int64_t a, int64_t b) { return a + b; }' handler 'add' returns null on null input;
-- SCALAR, the default: each argument is followed by its NULL flag (a NULL
-- argument reads 0), and *r_null makes the result NULL.
create function c_sum(a bigint, b bigint) returns bigint language c as 'int64_t sum(int64_t a, bool a_null, int64_t b, bool b_null, bool *r_null) {\nif (a_null && b_null) { *r_null = true; return 0; }\nreturn a + b;\n}' handler 'sum';
create function c_half(x double) returns double language c as 'double half(double x) { return x / 2; }' handler 'half' returns null on null input;
create function c_flag(b bool, k tinyint unsigned) returns int language c as 'int32_t flag(bool b, uint8_t k) { return b ? k : -(int32_t)k; }' handler 'flag' returns null on null input;
create function c_root(x float) returns float language c as '#include <math.h>\nfloat root(float x) { return sqrtf(x); }' handler 'root' returns null on null input;

drop table if exists t;
create table t(a bigint, b bigint, c double, d bool);
insert into t values (1, 10, 1.5, true), (2, null, 2.5, false), (null, 30, null, true), (null, null, -4.0, false);
select a, b, c_add(a, b), c_sum(a, b), c_half(c), c_flag(d, 7) from t order by a, b;
-- CONST arguments, a CONST NULL, a partial selection, implicit casts
select a, c_add(a, 100), c_add(a, null), c_sum(null, b) from t order by a, b;
select a, case when a > 1 then c_add(a, a) else -1 end from t order by a, b;
select a from t where c_add(a, b) > 5 order by a;
select c_add('7', 8), c_half(3), c_root(16);
select count(*), sum(c_add(result, 1)) from generate_series(1, 100000) g;

-- VECTOR: the handler is an XCall function, called once per batch on the
-- vectors themselves. It sees every NULL, returns strings, and fails with a
-- message in its context.
create function c_parity(a bigint) returns varchar(8) language c as 'int32_t parity(XCContext *ctx, XCVector *in, int32_t nin, XCVector *out, int32_t nout) {\nint32_t rc = xc_out_begin(&out[0]);\nif (rc) return rc;\nfor (int64_t i = 0; i < out[0].length; i++) {\nconst char *s = "none";\nif (!xc_is_null(&in[0], i)) {\nint64_t x = XC_FIXED(int64_t, &in[0], i);\nif (x < 0) { xc_ctx_error(ctx, "negative value %lld", (long long)x); return XC_ERR_TYPE; }\ns = x % 2 ? "odd" : "even";\n}\nif ((rc = xc_out_set_bytes(&out[0], i, (const uint8_t *)s, strlen(s)))) return rc;\n}\nreturn XC_OK;\n}' handler 'parity' mode vector;
select a, c_parity(a) from t order by a, b;
select c_parity(-3);
-- several values, picked by name; RETURNS NULL ON NULL INPUT keeps NULL rows
-- from a VECTOR handler too
create function c_divmod(a bigint, b bigint) returns (q bigint, r bigint) language c as 'int32_t dm(XCContext *ctx, XCVector *in, int32_t nin, XCVector *out, int32_t nout) {\nint32_t rc;\nif ((rc = xc_out_begin(&out[0])) || (rc = xc_out_begin(&out[1]))) return rc;\nfor (int64_t i = 0; i < out[0].length; i++) {\nint64_t a = XC_FIXED(int64_t, &in[0], i), b = XC_FIXED(int64_t, &in[1], i);\nif (b == 0) { xc_ctx_error(ctx, "division by zero"); return XC_ERR_TYPE; }\n*(int64_t *)xc_out_fixed(&out[0], i) = a / b;\n*(int64_t *)xc_out_fixed(&out[1], i) = a % b;\n}\nreturn XC_OK;\n}' handler 'dm' mode vector returns null on null input;
select a, b, c_divmod(b, a).q, c_divmod(b, a).r from t order by a, b;
create table tv(id int, v vecf32(3));
insert into tv values (1, '[1,2,3]'), (2, null), (3, '[0.5,0.5,1]');
create function c_vsum(v vecf32(3)) returns double language c as 'int32_t vsum(XCContext *ctx, XCVector *in, int32_t nin, XCVector *out, int32_t nout) {\nint32_t rc = xc_out_begin(&out[0]);\nif (rc) return rc;\nfor (int64_t i = 0; i < out[0].length; i++) {\nconst uint8_t *p;\nint64_t n = xc_bytes(&in[0], i, &p);\ndouble s = 0;\nfor (int64_t k = 0; k < n / 4; k++) s += ((const float *)p)[k];\n*(double *)xc_out_fixed(&out[0], i) = s;\n}\nreturn XC_OK;\n}' handler 'vsum' mode vector returns null on null input;
select id, c_vsum(v) from tv order by id;
-- A VECTOR return keeps its declared dimension: the handler sizes each value
-- from out[0].typ.width.
create function c_vfill(x double) returns vecf32(3) language c as 'int32_t vfill(XCContext *ctx, XCVector *in, int32_t nin, XCVector *out, int32_t nout) {\nint32_t rc = xc_out_begin(&out[0]);\nif (rc) return rc;\nif (out[0].typ.width != 3) return XC_ERR_DIM;\nfloat v[3];\nfor (int64_t i = 0; i < out[0].length; i++) {\nfor (int k = 0; k < 3; k++) v[k] = (float)XC_FIXED(double, &in[0], i);\nif ((rc = xc_out_set_bytes(&out[0], i, (const uint8_t *)v, sizeof v))) return rc;\n}\nreturn XC_OK;\n}' handler 'vfill' mode vector returns null on null input;
select id, c_vfill(id) from tv order by id;
show create function c_vfill;
create function sql_vfirst(v vecf32(3)) returns bigint language sql as 'select 1';
select sql_vfirst(v) from tv where id = 1;
show create function c_add;
show create function c_divmod;

-- refused at CREATE FUNCTION: a compile error, a handler whose signature
-- does not match the mode, types a SCALAR function cannot take, several
-- values without MODE VECTOR, no HANDLER, LANGUAGE LIB without c-lib-dir
create function c_bad(a bigint) returns bigint language c as 'int64_t bad(int64_t a) { return a + b; }' handler 'bad' returns null on null input;
create function c_bad(a bigint) returns bigint language c as 'int64_t bad(int64_t a) { return a; }' handler 'bad';
create function c_bad(a bigint) returns bigint language c as '#include <stdio.h>\nint64_t bad(int64_t a) { return a; }' handler 'bad' returns null on null input;
create function c_bad(a varchar(10)) returns bigint language c as 'x' handler 'bad';
create function c_bad(a bigint) returns (x bigint, y bigint) language c as 'x' handler 'bad';
create function c_bad(a bigint) returns bigint language c as 'int64_t bad(int64_t a) { return a; }';
create function c_bad(a bigint) returns bigint language c as 'x' handler 'xc__bad';
create function l_add(a bigint, b bigint) returns bigint language lib as 'xcall_sdk.so' handler 'xc_test_add_i64';
select name from mo_catalog.mo_user_defined_function where db = 'udf_native' and name like '%bad%';

-- only the sys account's root or moadmin creates native functions; other
-- accounts call them by the ordinary privileges
create account native_acc admin_name 'admin' identified by '111';
-- @session:id=1&user=native_acc:admin&password=111
create database native_x;
use native_x;
create function c_add(a bigint, b bigint) returns bigint language c as 'int64_t add(int64_t a, int64_t b) { return a + b; }' handler 'add';
create function c_add(a bigint, b bigint) returns bigint language lib as 'x.so' handler 'add';
drop database native_x;
-- @session
drop account native_acc;

drop function c_add(bigint, bigint);
drop function c_divmod(bigint, bigint);
drop function c_vsum(vecf32);
drop function c_vfill(double);
drop function sql_vfirst(vecf32);
drop database udf_native;
