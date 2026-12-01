-- issue #33466: SQL PREPARE of SHOW VARIABLES WHERE Variable_name = ? advertises
-- one parameter, and every EXECUTE applies the current bound value through the
-- existing same-session SHOW predicate evaluator. issue #33467: PREPARE/EXECUTE
-- of a literal SHOW COLLATION LIKE statement returns the same rows as the
-- direct statement. Misses, SQL NULL, wrong arity, reuse and DEALLOCATE keep
-- their existing contracts; a parametrized marker in LIKE stays rejected.
--success
set @p = 'autocommit';
--success
show variables where Variable_name = 'autocommit';
--success
show variables where Variable_name between 'autocommit' and 'autocommit';
--success
prepare pv from 'show variables where Variable_name = ?';
--success
execute pv using @p;
--success
set @p = 'no_such_variable_zz9';
--success
execute pv using @p;
--success
set @p = NULL;
--success
execute pv using @p;
--success
set @p = 'autocommit';
--error
execute pv;
--error
execute pv using @p, @p;
--success
execute pv using @p;
--success
prepare pv_range from 'show variables where Variable_name between ? and ?';
--success
execute pv_range using @p, @p;
--success
execute pv_range using @p, @p;
--success
deallocate prepare pv_range;
--success
deallocate prepare pv;
--error
execute pv using @p;
--error
prepare pv_bad_like from 'show variables like ?';
--error
prepare pc_bad_like from 'show collation like ?';
--success
show collation like 'utf8mb4_general_ci';
--success
prepare pc from 'show collation like ''utf8mb4_general_ci''';
--success
execute pc;
--success
execute pc;
--success
prepare pc_nm from 'show collation like ''nonsense_zz9''';
--success
execute pc_nm;
--success
deallocate prepare pc;
--success
deallocate prepare pc_nm;
-- issue #33466 regression: a parametrized LIKE ESCAPE follows the engine's
-- execute-time constant specialization. The witness pattern needs the bound
-- escape to match, so '!' returns the sole max_allowed_packet row and '/'
-- unescapes nothing; a genuinely invalid multi-character escape errors
-- server-side with correct arity, and the same prepared handle executes
-- successfully again after the error, on this same session.
--success
show variables where Variable_name like 'max!_allowed!_packet' escape '!';
--success
show variables where Variable_name like 'max!_allowed!_packet' escape '/';
--success
prepare pv_esc from 'show variables where Variable_name like ''max!_allowed!_packet'' escape ?';
--success
set @e = '##';
--error
execute pv_esc using @e;
--success
set @e = '!';
--success
execute pv_esc using @e;
--success
set @e = '/';
--success
execute pv_esc using @e;
--success
set @e = '!';
--success
execute pv_esc using @e;
--success
deallocate prepare pv_esc;
-- issue #33466 regression: a strongly typed non-ESCAPE operand keeps its
-- bound typed execution; only the constant-required LIKE ESCAPE operand is
-- specialized. ABS and addition with an integer user variable return the same
-- rows as the direct literal controls on the same session.
--success
set @n = cast(-7 as signed);
--success
show variables where Variable_name = 'autocommit' and abs(-7) = 7;
--success
prepare pv_absm from 'show variables where Variable_name = ''autocommit'' and abs(?) = 7';
--success
execute pv_absm using @n;
--success
show variables where Variable_name = 'autocommit' and (-7 + 1) = -6;
--success
prepare pv_addm from 'show variables where Variable_name = ''autocommit'' and (? + 1) = -6';
--success
execute pv_addm using @n;
--success
deallocate prepare pv_absm;
--success
deallocate prepare pv_addm;
-- issue #33466 regression: markers nested inside the ESCAPE operand keep
-- their bound scalar type, so the operand folds to the same constant the
-- direct literal form produces and the ABS overload still reads an integer.
--success
set @n2 = cast(-1 as signed);
--success
show variables where Variable_name like 'max!_allowed!_packet' escape substring('!/', abs(-1), 1);
--success
prepare pv_escneg from 'show variables where Variable_name like ''max!_allowed!_packet'' escape substring(''!/'', abs(?), 1)';
--success
execute pv_escneg using @n2;
--success
deallocate prepare pv_escneg;
-- review regression: SELECT '!' INTO @e loads the typed escape marker
-- exactly like SET does, and a '/' rebind selects no rows (the review's
-- SELECT INTO chain violated the escape contract before the typed-bytes fix).
--success
prepare pv_intoe from 'show variables where Variable_name like ''max!_allowed!_packet'' escape ?';
--success
set @e = '!';
--success
execute pv_intoe using @e;
--success
select '!' into @e;
--success
execute pv_intoe using @e;
--success
select '/' into @e;
--success
execute pv_intoe using @e;
--success
select '!' into @e;
--success
execute pv_intoe using @e;
--success
select _binary'!' into @be;
--success
execute pv_intoe using @be;
--success
deallocate prepare pv_intoe;
