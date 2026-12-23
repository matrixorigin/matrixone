# SQL UDF argument guard literal provenance

Revision 1, scoped to [#34196](https://github.com/matrixorigin/matrixone/issues/34196).

A demanded SQL UDF invocation must evaluate omitted arguments and propagate their errors. The planner uses a total `IS NOT NULL(IS NULL(arg))` condition and a single-result `CASE` to retain demand and short circuiting. If the body is a binary literal, the synthetic result must retain the body's literal provenance for numeric consumption. Ordinary user-authored `CASE` remains a computed value.

The planner reserves CASE overload 1 for this internal guard, using the existing function object ID representation. The body remains a literal under the guard. The executor publishes its binary flag only for the result of this overload, and consumers that replace a literal with a numeric constant retain the guard. The overload does not introduce a new operator, subquery program, storage format, or execution owner.

MORPC v135 admits this identity (`MORPCLatestVersion` on the verified official base was 134). The binder, persisted expression feature walk, compile and remote pipeline admission require v135 for the marked expression. Prepared statement migration records the same floor. A v134 deployment rejects an expression that requires the new identity, while ordinary CASE and legacy unguarded literals continue to use existing overloads. The immediate predecessor test exercises the feature after serialization at both v134 and v135.

Acceptance covers direct and scalar-argument HEX numeric consumers, a multi-row argument error, an ordinary CASE control, and prepared SET's literal-versus-computed-value distinction. Existing UDF argument-demand tests continue to cover unselected calls and conditional arguments.
