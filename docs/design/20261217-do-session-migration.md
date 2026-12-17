# DO execution and connection migration

Design review status `PENDING_REVIEW`

## Executing DO

`DO` evaluates expressions in order, discards expression results, and
publishes explicit user-variable assignments as they complete. Scalar reads
use the statement's transaction and authorization. An error stops evaluation.
Completed session-variable writes stay visible, including when a later
assignment produces an ERR packet.

The catalog write preserves the definition bytes through its internal SQL literal.
The SQL procedure interpreter borrows each parsed `DO` from the body parsed
under its stored creation mode. The computation wrapper releases its own
resources and the interpreter owns the body tree through the entire call.
The procedure statement follows the background executor's ordinary
authorization and transaction path. Bare names can bind to procedure locals.
User and system variable references use the owning connection. The next
statement sees a generated key from a successful procedure insert under the
same duplicate-key rules as a client insert. Statements that fail or generate
no key preserve the existing session ID.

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
   A successful connection reset starts a new generation.
3. Raw replay preserves dependency ordering and is allowed when the source
   can attest to reconstructible state. Stable literals qualify. Mutable
   system reads, inherited defaults, ambiguous parse modes, and prepared or
   procedure assignments can require typed values. A login copies the
   account's read-only default, so legacy replay requires proof of an
   explicit captured assignment. A pending isolation override belongs to the
   next owned transaction. Once assigned, migration needs typed state even
   after consumption, since raw history can still contain its original SET.
4. The proxy verifies the target's principal and capabilities before replay
   and import. The CN restores typed values, an optional pending isolation
   override, and the supported connection state. The proxy switches the
   tunnel only after target success. On failure it discards that target and
   keeps the source connection.

## Rollout

Deploy the updated proxy and CNs together through the supported shutdown
upgrade. A target below protocol v22 needs a complete and attested raw journal.
An unsafe transfer leaves the connection on its source until it can migrate
with typed state or the client reconnects. No persistent catalog change is
needed for the DO or connection-state changes.
