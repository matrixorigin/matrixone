Snapshot and restore
====================

Use the plural manager ``client.snapshots`` for lifecycle operations.
The singular ``client.snapshot(name)`` returns a scoped reader. It does
not change the default snapshot for the rest of the client.

Database snapshot
-----------------

The following examples assume a connected client with access to the
``sales`` database. Choose a unique snapshot name.

.. code-block:: python

   name = "sales_before_import"
   snapshot = client.snapshots.create(name, level="database", database="sales")
   print(client.snapshots.get(name))
   for item in client.snapshots.list():
       print(item.name)

   with client.snapshot(name) as reader:
       rows = reader.execute("SELECT * FROM sales.orders").fetchall()

For a single table, use ``level="table", database="sales", table="orders"``.
The other levels are ``"account"`` and ``"cluster"``. Privileges depend on
the scope. A snapshot read leaves live data unchanged.

Restoring live data
-------------------

Restore replaces live data. Verify the account, database and snapshot,
stop conflicting writes, and preserve a recovery point before proceeding.
Run this separate step only when a restore is intended.

.. code-block:: python

   client.restore.restore_database(
       snapshot_name=name, account_name="tenant_a", database_name="sales"
   )

Check the restored tables before resuming writes. Delete a snapshot only
after it is no longer needed for recovery.

.. code-block:: python

   client.snapshots.delete(name)

AsyncClient
-----------

Use the same managers and await their operations. Use an asynchronous
context manager for scoped reads.

.. code-block:: python

   async def read_snapshot(client, name):
       await client.snapshots.create(name, level="database", database="sales")
       async with client.snapshot(name) as reader:
           result = await reader.execute("SELECT * FROM sales.orders")
           return result.fetchall()

The snapshot remains available after leaving the context. Use
``await client.snapshots.delete(name)`` to remove it.
