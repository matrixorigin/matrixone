# DO execution and connection migration

Design review status `PENDING_REVIEW`

## Executing DO

`DO` evaluates expressions in order, discards expression results, and
publishes explicit user-variable assignments as they complete. Scalar reads
use the statement's transaction and authorization. An error stops evaluation.
Completed session-variable writes stay visible, including when a later
assignment produces an ERR packet. An unprepared DO checks every expression
for parameter markers before evaluation, including when a procedure borrows
a DO from its parsed body.

The catalog write preserves the definition bytes through its internal SQL literal.
The SQL procedure interpreter borrows each parsed `DO` and quoted `PREPARE`
from the body parsed under its stored creation mode. The interpreter owns
the body tree throughout the call. Both direct procedure `DO` and
procedure-prepared `DO` bind the routine's creation SQL mode during runtime
evaluation (including derived scalar `SELECT` queries) and restore the
caller's mode on return. Any quoted `PREPARE` captures the owning
connection's rewrite policy; creation-mode parsing, rebind behavior, and the
source-CN migration restriction apply specifically to procedure-prepared `DO`
(including statements whose stored-mode parse fails or splits into multiple
statements when caller mode would parse them as a single `DO`). Ordinary
quoted non-`DO` `PREPARE` continues parsing its inner SQL in caller mode, as
covered by the non-`DO` `SELECT` control in `pkg/tests/issues/isolated/do_test.go`.
The procedure statement follows the background executor's ordinary
authorization and transaction path. Inside `DO` expressions, bare names bind
to procedure locals while explicit `@user` variables read the owning session;
other procedure statements preserve their existing variable bindings. System
variable references use the owning connection. The next statement sees a
generated key from a successful procedure insert under the same duplicate-key
rules as a client insert. Statements that fail or generate no key preserve
the existing session ID.

## Proxy and CN state

1. The proxy owns the request boundary. It runs migration after a complete
   response when the wire is idle and transaction status permits transfer.
   The CN independently checks its session and transaction state before
   exporting. Connection-local locks, cursors, pending prepared data, or
   other state outside the negotiated representation can veto transfer.
2. The proxy publishes a SET journal entry after the corresponding terminal
   OK. ERR, packet ambiguity, untracked writes, and journal overflow can
   make raw history incomplete. A SET list may have applied earlier writes
   before ERR, so the proxy then requires both authoritative CN snapshots.
   A successful SET containing a GLOBAL assignment discards both journals
   and requires both snapshots. Typed import restores the session-local
   effects of mixed lists. A successful connection reset starts a new
   generation.
3. Raw replay preserves dependency ordering and is allowed when the source
   can attest to reconstructible state. Stable literals qualify. Mutable
   system reads, ambiguous parse modes, and prepared or procedure assignments
   can require typed values. Login copies mutable account defaults such as
   isolation, access mode, SQL mode, time zone, and autocommit. That initial
   state requires typed restoration because a fresh target login can observe
   another generation of those defaults. A pending isolation override
   belongs to the next owned transaction. Once assigned, it requires typed
   migration even after consumption because raw history still contains its SET.
4. The proxy verifies the target's principal and capabilities before replay
   and import. The CN restores typed values, an optional pending isolation
   override, and the supported connection state. The destination CN keeps
   ownership of its runtime filter limits. Internal preparation commits
   before import restores the idle client's autocommit status. Initialization
   and each replayed SET require a MySQL OK response before the final import. The
   proxy switches the tunnel only after a successful import. On failure it
   discards that target and keeps the source connection.

## Rollout

Deploy the updated proxy and CNs together through the supported shutdown
upgrade. A target below protocol v22 needs a complete and attested raw journal.
An unsafe transfer leaves the connection on its source until it can migrate
with typed state or the client reconnects. No persistent catalog change is
needed for the DO or connection-state changes.
