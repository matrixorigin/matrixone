# DO execution and connection migration

`DO` evaluates expressions in order and discards their results. Each explicit
user-variable assignment takes effect as it completes. A later expression
error stops evaluation. The parser marks DO statements that contain parameter
markers, including markers in subqueries and in nested procedure statements.
Unprepared DO rejects the statement before evaluating any expression.

SQL procedure definitions retain their original body text. A call parses that
text under the creation SQL mode and owns the parsed tree for the duration of the
call. Direct procedure DO and procedure-prepared DO use that mode through
execution and reprepare, including in derived scalar queries. The caller's
mode governs ordinary quoted non-DO PREPARE. The procedure's background
executor applies the usual transaction and authorization checks. In a DO
expression, bare names can resolve to procedure locals and explicit `@user`
references read the owning connection.

The CN exports values assigned by DO as typed user variables. For example,
`DO @origin := connection_id()` preserves the connection ID evaluated on the
source. The existing migration protocol requires a v22+ target to carry those
values when the source flags them as unreplayable.

The destination reparses prepared statements under the restored database and
SQL mode. The source requires a typed system-variable snapshot and a v22+
target for prepared DO. It refuses transfer if the prepared handle's mode
differs from the current session mode or if a procedure prepared the DO under
its creation mode. The migration payload cannot represent a separate
prepare-time mode. The source also refuses handles whose prepare-time database
or remap cannot be reconstructed from the exported database.
