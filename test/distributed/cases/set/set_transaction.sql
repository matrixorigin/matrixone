-- just pass syntax check. no actual semantic action.
set transaction isolation level read committed;
set global transaction isolation level read committed , read write , isolation level read committed , read only;
set session transaction isolation level read committed , read write , isolation level read committed , read only;
set session transaction isolation level read committed , isolation level read uncommitted , isolation level repeatable read , isolation level serializable;
-- READ ONLY setters are not implemented; do not silently accept them.
set transaction read only;
set session transaction read only;
set global transaction read only;
set transaction read write;
set session transaction_read_only = 1;
set session tx_read_only = 1;
set session transaction_read_only = 0;
set session tx_read_only = 0;
set session transaction_read_only = true;
set session transaction_read_only = (1 = 1);
set session tx_read_only = true;
set session transaction_read_only = default;
set session transaction_read_only = false;
set session tx_read_only = false;
