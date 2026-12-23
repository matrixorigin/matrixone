-- issue #35135: SHOW name filters honor escaped LIKE metacharacters and
-- the current session NO_BACKSLASH_ESCAPES mode, including prepared reuse.
--success
set @saved_mode_35135 = @@session.sql_mode;
--success
set session sql_mode = '';
--success
show variables like 'max\_allowed\_packet';
--success
show global variables like 'interactive\_timeout';
--success
show collation like 'utf8mb4\_bin';
--success
show variables like 'max_allowed_packet';
--success
show global variables like 'interactive_timeout';
--success
show collation like 'utf8mb4_bin';
--success
show collation like '%4\_bin';
--success
show collation like 'utf8mb4\%';
--success
show collation like 'utf8mb4\_bix';
--success
show collation like 'utf8mb4\\\\_bin';
--success
show collation like 'utf8mb4_bin\\';
--success
show collation like 'utf8mb4______ai_ci';
--success
show collation like 'utf8mb4%';
--success
show collation;
--success
prepare pv_35135 from 'show variables like ''max\_allowed\_packet''';
--success
execute pv_35135;
--success
prepare pc_35135 from 'show collation like ''utf8mb4\_bin''';
--success
execute pc_35135;
--success
set session sql_mode = 'NO_BACKSLASH_ESCAPES';
--success
show variables like 'max\_allowed\_packet';
--success
show global variables like 'interactive\_timeout';
--success
show collation like 'utf8mb4\_bin';
--success
show collation like '%4\_bin';
--success
execute pv_35135;
--success
execute pc_35135;
--success
show collation like 'utf8mb4%';
--success
set session sql_mode = '';
--success
show variables like 'max\_allowed\_packet';
--success
show collation like 'utf8mb4\_bin';
--success
execute pv_35135;
--success
execute pc_35135;
--success
deallocate prepare pv_35135;
--success
deallocate prepare pc_35135;
--success
set session sql_mode = @saved_mode_35135;
