==============
Row Versioning
==============

What Is Row Versioning
----------------------

Row versioning makes a table keep the past states of its rows next to their
current state. A regular ``SELECT`` returns the current state, exactly as in a
table without versioning. A ``SELECT`` that names a version returns that
version: the state of the row after a given write, or the state of the row at a
given time. Each version is kept for a configurable time.

Typical uses are:

* an audit trail of every change to a row, including deletions;
* "as of" reads: the state of a row, or of a whole partition, at a past time;
* recovering the earlier state of a row after a bad write or delete.

Row versioning is a ScyllaDB extension of CQL, enabled per table when the table
is created. It stores versions as ordinary rows, so it changes neither the
SSTable format nor the replication protocol: repair, streaming, hints, backups
and tablet migration handle versions as any other rows.

How versions are stored
~~~~~~~~~~~~~~~~~~~~~~~

The last clustering column of a versioned table is its *version column*. The
primary key without the version column is the *logical key*: it names a
*logical row*, the row as the application sees it. Every logical row is stored
as several rows that differ only in the version column:

* The *latest row*, with version ``9223372036854775807`` (the largest
  ``bigint``), holds the current state of the logical row.
* One *history row* per write, with the write timestamp as its version, holds
  the state of the logical row after that write. A ``DELETE`` of the logical
  row adds a history row that has the *deleted column* set to ``true``.

Every write updates the latest row and adds a history row in a single mutation
of a single partition, so a replica applies both or neither.

For example, after two writes to the logical row ``(store = 1, product =
'apple')`` of the table created in the next section, the partition holds
three rows:

.. code-block:: none

    store | product | ver                 | price | currency | deleted
   -------+---------+---------------------+-------+----------+---------
        1 |   apple | 9223372036854775807 |  1.25 |      EUR |    null
        1 |   apple |                2000 |  1.25 |      EUR |    null
        1 |   apple |                1000 |  1.20 |      EUR |    null

The examples on this page use small timestamps such as ``1000`` for
readability. Real write timestamps, and therefore real versions, are
microseconds since the Unix epoch. On a table with CDC enabled, writes with
such timestamps fail; see `Interaction with Other Features`_.

Creating a Versioned Table
--------------------------

Versioning is enabled with the ``versioning`` table option of
``CREATE TABLE``:

.. code-block:: cql

   CREATE TABLE ks.prices (
       store int,
       product text,
       ver bigint,
       price decimal,
       currency text,
       deleted boolean,
       PRIMARY KEY (store, product, ver)
   ) WITH CLUSTERING ORDER BY (product ASC, ver DESC)
     AND versioning = {'deleted_column': 'deleted', 'history_ttl': '604800'};

Here ``ver`` is the version column, ``(store, product)`` is the logical key, and
each version is kept for 7 days. The column names are free to choose.

The ``versioning`` option takes the following sub-options. Both are required,
and their values are strings:

.. list-table::
   :widths: 20 80
   :header-rows: 1

   * - Sub-option
     - Description
   * - ``deleted_column``
     - The name of a regular ``boolean`` column. Only ``DELETE`` writes it: the
       version that a ``DELETE`` adds has it set to ``true``. In all other
       versions, and in the latest row, it is ``null``. Writes cannot set it.
   * - ``history_ttl``
     - How long each version is kept, in seconds, counted from the time the
       write that created it is executed, not from its version (timestamp).
       ``'0'`` keeps the versions forever. The maximum is
       ``'630720000'`` (20 years). See `Retention`_.

The table must meet these requirements:

* The last clustering column is the version column. It must be of type
  ``bigint`` and have descending clustering order (``CLUSTERING ORDER BY (...,
  ver DESC)``), so the latest row and the newest versions come first. The
  version column may be the only clustering column; see
  `Tables keyed by partition only`_.
* The deleted column is a regular (not primary key, not static) ``boolean``
  column.

``CREATE TABLE`` rejects the ``versioning`` option on:

* counter tables;
* tables with static columns;
* tables with non-frozen collection or user-defined type columns (frozen ones
  are supported);
* ``COMPACT STORAGE`` tables;
* tables with a :ref:`per-row TTL <cql-per-row-ttl>` column;
* tables with ``TimeWindowCompactionStrategy`` (see `Compaction`_);
* tables in keyspaces with :ref:`strong consistency <consistency-option>`;
* tables that use the ``logstor`` storage engine, which does not allow
  clustering columns.

``CREATE MATERIALIZED VIEW`` does not accept the ``versioning`` option.

The ``versioning`` option can be used only after all nodes in the cluster
support the ``ROW_VERSIONING`` cluster feature; see
`Upgrades and rollback`_.

Versioning is chosen when the table is created and stays for the life of the
table. ``ALTER TABLE`` cannot enable it on an existing table or disable it; see
`Schema Changes`_.

Writing
-------

Every write sets the whole row
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Each version holds the whole row, so every ``INSERT`` and ``UPDATE`` must set
every regular column except the deleted column. A column can be set to
``null``:

.. code-block:: cql

   INSERT INTO ks.prices (store, product, price, currency)
       VALUES (1, 'apple', 1.20, 'EUR') USING TIMESTAMP 1000;

   UPDATE ks.prices USING TIMESTAMP 2000
       SET price = 1.25, currency = 'EUR'
       WHERE store = 1 AND product = 'apple';

   INSERT INTO ks.prices (store, product, price, currency)
       VALUES (1, 'pear', null, 'EUR');

A write names a logical row: the version column is either omitted, as above,
or set to ``9223372036854775807``, which is what a read of the latest row
returns. A row read with ``SELECT *`` can therefore be written back by its full
primary key, as long as the deleted column is left out:

.. code-block:: cql

   UPDATE ks.prices SET price = 0.90, currency = 'EUR'
       WHERE store = 1 AND product = 'pear' AND ver = 9223372036854775807;

An ``UPDATE`` or ``DELETE`` that names several logical rows, for example with
``product IN ('apple', 'pear')``, adds a version to each of them.

``INSERT JSON`` sets the columns missing from the JSON value to ``null``, as
usual (``DEFAULT NULL``), except the deleted column. With ``DEFAULT UNSET``,
the JSON value must contain every regular column except the deleted column.

The following writes are rejected:

* a write that leaves out a regular column, or binds an ``UNSET`` value to it
  (also ``INSERT JSON ... DEFAULT UNSET`` with a missing column);
* a write that sets the deleted column; use ``DELETE`` instead;
* a write that sets the version column to any value other than
  ``9223372036854775807``, or that does not name the rest of the logical key;
* ``DELETE`` of individual columns (``DELETE price FROM ...``); write the row
  with ``null`` values instead;
* conditional writes (lightweight transactions): ``IF NOT EXISTS``,
  ``IF EXISTS`` and ``IF <condition>``;
* writes with ``USING TIMESTAMP 9223372036854775807``, a timestamp reserved for
  the latest rows.

Versions and write timestamps
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The version of a write is its timestamp, in microseconds: the ``USING
TIMESTAMP`` value, the client-side timestamp the driver sent, or else the time
on the coordinator. ``WRITETIME()`` of any non-null column of a version returns
the same value. This has a few consequences:

* Writes to the same logical row with the same timestamp make a single
  version. Their cells are merged one by one, so if they set different values
  the version can hold some values of each write, and if they have different
  TTLs it can differ from the latest row.
  The statements of a batch share the batch's timestamp, so the writes of one
  logical row in a batch make one version.
* A write with a timestamp older than the latest row's adds its version in the
  middle of the history and does not change the latest row, which keeps the
  newest write, as in a table without versioning.
* A retried write gets a new version unless it carries the same timestamp.
  Use client-side timestamps (check the timestamp generator setting of your
  driver) or ``USING TIMESTAMP``, so that a retry writes the same version again
  instead of adding a duplicate.
* The order of versions is the order of the writers' clocks. Keep the clocks of
  clients, or of the nodes when server-side timestamps are used, synchronized.

UPDATE and null values
~~~~~~~~~~~~~~~~~~~~~~

As in a table without versioning, an ``UPDATE`` writes no row marker. An
``UPDATE`` that sets every column to ``null`` therefore removes the latest row
of a logical row that was only ever written by ``UPDATE``, while its version is
kept as a row with only ``null`` values. Use ``INSERT`` to write a row that may
have only ``null`` values.

In versions that were not written by ``DELETE``, the deleted column is
``null``, not ``false``. Test it with ``deleted = true`` in the application.

Reading
-------

Reading the current state
~~~~~~~~~~~~~~~~~~~~~~~~~

A ``SELECT`` that does not restrict the version column reads the latest rows
only. ScyllaDB adds ``ver = 9223372036854775807`` to its ``WHERE`` clause:

.. code-block:: cql

   SELECT * FROM ks.prices WHERE store = 1 AND product = 'apple';

.. code-block:: none

    store | product | ver                 | currency | deleted | price
   -------+---------+---------------------+----------+---------+-------
        1 |   apple | 9223372036854775807 |      EUR |    null |  1.25

The version column and the deleted column are ordinary columns of the table, so
``SELECT *`` returns them, with ``9223372036854775807`` and ``null``. A deleted
logical row is not returned.

The following work as in a table without versioning, on the latest rows only:
``LIMIT``, ``PER PARTITION LIMIT``, paging, ``ORDER BY``, ``count(*)`` and other
aggregates, ``SELECT JSON``, and prepared statements, which get no extra bind
markers. Restrictions on regular columns still need ``ALLOW FILTERING`` and
match the latest rows only. See `Query restrictions`_ for the exceptions.

Reading versions
~~~~~~~~~~~~~~~~

A ``SELECT`` that restricts the version column reads the rows it names, history
rows included. ScyllaDB adds nothing to it.

A specific version:

.. code-block:: cql

   SELECT ver, price, currency, deleted FROM ks.prices
       WHERE store = 1 AND product = 'apple' AND ver = 1000;

All versions of a logical row, newest first:

.. code-block:: cql

   SELECT ver, price, currency, deleted FROM ks.prices
       WHERE store = 1 AND product = 'apple' AND ver < 9223372036854775807;

A range that includes ``9223372036854775807``, such as ``ver > 1000`` or
``ver <= 9223372036854775807``, also returns the latest row. Use
``ver < 9223372036854775807`` to read the versions only.

The newest version written at or before time ``T``:

.. code-block:: cql

   SELECT ver, price, currency, deleted FROM ks.prices
       WHERE store = 1 AND product = 'apple' AND ver <= 1500 LIMIT 1;

A version with ``deleted = true`` means that the logical row did not exist at
that time. This query alone can miss the state at ``T``, because a version
expires ``history_ttl`` seconds after it was *written*, even while it is still
the current state (see `Retention`_). The following recipe also answers for a
logical row whose current state is older than ``history_ttl``:

#. Read the latest row and the write time of a column that is never ``null``
   (``WRITETIME()`` of a ``null`` value is ``null``):

   .. code-block:: cql

      SELECT price, currency, WRITETIME(currency) FROM ks.prices
          WHERE store = 1 AND product = 'apple';

   If a row is returned and its write time is not after ``T``, it is the state
   at ``T``.

#. Otherwise, read the newest version not newer than ``T``:

   .. code-block:: cql

      SELECT ver, price, currency, deleted FROM ks.prices
          WHERE store = 1 AND product = 'apple' AND ver <= 1500 LIMIT 1;

   * A version with ``deleted = null`` is the state at ``T``, unless the
     logical row expired by TTL before ``T``, or a newer version written
     before ``T`` has already expired because its TTL was shorter (see
     `Retention`_).
   * A version with ``deleted = true`` means that the logical row did not exist
     at ``T``.
   * No row means either that the logical row did not exist at ``T``, or that
     the version in effect at ``T`` has expired. The two cannot be told apart.

The state of a whole partition at time ``T``, one row per logical row:

.. code-block:: cql

   SELECT product, ver, price, currency, deleted FROM ks.prices
       WHERE store = 1 AND ver <= 1500
       GROUP BY store, product ALLOW FILTERING;

Each group returns its first row, which is the newest version not newer than
``T``. Ignore the rows with ``deleted = true``. As with a single logical row,
logical rows whose version at ``T`` has expired are missing; read the latest
rows of the partition as in step 1 to complete the result.

Query restrictions
~~~~~~~~~~~~~~~~~~

* As for any clustering column, a restriction on the version column needs
  ``ALLOW FILTERING`` unless every clustering column before it is restricted
  with ``=`` or ``IN``.
* A multi-column restriction on the clustering columns, such as
  ``(product) > ('a')`` or ``(product) IN (('apple'), ('pear'))``, cannot be
  combined with the restriction that ScyllaDB adds to a read of the latest
  rows, and fails with ``Mixing single column relations and multi column
  relations``. Use single-column restrictions instead, such as ``product >
  'a'`` or ``product IN ('apple', 'pear')``. For ``=`` and ``IN``, you can also
  include the version column in the tuple, which reads the latest rows by
  their full primary key: ``(product, ver) IN (('apple',
  9223372036854775807), ('pear', 9223372036854775807))``.
* An unpaged read of the latest rows with ``IN`` on the partition key and
  ``ORDER BY`` is rejected unless it restricts every clustering column but the
  version column with ``=`` or ``IN``, and filters no other column. As in any
  table, a paged read with ``IN`` on the partition key and ``ORDER BY`` is
  rejected too.
* ``SELECT DISTINCT`` lists partitions, and gets no version restriction. It
  also lists partitions that hold only versions, for example after all their
  logical rows were deleted. To list the partitions that have current rows,
  use ``SELECT store FROM ks.prices PER PARTITION LIMIT 1``.

Deleting and Purging
--------------------

Deleting a logical row
~~~~~~~~~~~~~~~~~~~~~~

A ``DELETE`` that names logical rows by their logical key, or by their full key
with version ``9223372036854775807``, deletes their latest rows and adds a
version marked as deleted to each. The earlier versions stay:

.. code-block:: cql

   DELETE FROM ks.prices USING TIMESTAMP 3000
       WHERE store = 1 AND product = 'apple';

   SELECT ver, price, currency, deleted FROM ks.prices
       WHERE store = 1 AND product = 'apple' AND ver < 9223372036854775807;

.. code-block:: none

    ver  | price | currency | deleted
   ------+-------+----------+---------
    3000 |  null |     null |    True
    2000 |  1.25 |      EUR |    null
    1000 |  1.20 |      EUR |    null

Nothing is rolled back: the logical row disappears from regular reads, and a
later write brings it back with a new current state. A ``DELETE`` of a logical
row that does not exist also adds a version marked as deleted.

Purging
~~~~~~~

Any other ``DELETE`` purges the rows it names, as in a table without
versioning, history rows included, and adds no version:

.. code-block:: cql

   -- One version.
   DELETE FROM ks.prices WHERE store = 1 AND product = 'apple' AND ver = 1000;

   -- The versions written before a time. The current state stays.
   DELETE FROM ks.prices WHERE store = 1 AND product = 'apple' AND ver < 1500;

   -- All versions of a logical row. The current state stays.
   DELETE FROM ks.prices WHERE store = 1 AND product = 'apple'
       AND ver < 9223372036854775807;

   -- A logical row with all of its versions.
   DELETE FROM ks.prices WHERE store = 1 AND product = 'apple'
       AND ver <= 9223372036854775807;

   -- A whole partition, or a range of logical rows, with all their versions.
   DELETE FROM ks.prices WHERE store = 1;
   DELETE FROM ks.prices WHERE store = 1 AND product >= 'a' AND product < 'b';

``TRUNCATE`` also removes all versions. A single ``DELETE`` cannot both delete
and purge: ``ver IN (9223372036854775807, 1000)`` is rejected.

A purge leaves no trace in the history: a purged logical row disappears from
regular reads, and version reads cannot tell that it existed. To erase the
data of a logical row, for example personal data, purge it with ``ver <=
9223372036854775807``; a regular ``DELETE`` only hides it from regular reads.
The purged data stays in the table's SSTables until compaction removes it, as
described in `Reclaiming disk space`_. Copies in CDC log tables, snapshots and
backups are not affected.

Tables keyed by partition only
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

When the version column is the only clustering column, the partition key is
the logical key, so a ``DELETE`` of the partition is a logical delete that keeps
the history. To purge such a partition, restrict the version column:

.. code-block:: cql

   CREATE TABLE ks.profiles (
       id int,
       ver bigint,
       name text,
       email text,
       gone boolean,
       PRIMARY KEY (id, ver)
   ) WITH CLUSTERING ORDER BY (ver DESC)
     AND versioning = {'deleted_column': 'gone', 'history_ttl': '0'};

   -- Logical delete: adds a version with gone = true.
   DELETE FROM ks.profiles WHERE id = 1;

   -- Purge: removes the partition with all its versions.
   DELETE FROM ks.profiles WHERE id = 1 AND ver <= 9223372036854775807;

Reclaiming disk space
~~~~~~~~~~~~~~~~~~~~~

A purge writes tombstones, and an expired version becomes an expired cell. Both
take disk space until compaction removes them, which happens only as allowed by
the table's :ref:`tombstone_gc <ddl-tombstones-gc>` mode. In the default
``repair`` mode, they are removed only after the table is repaired, so without
regular repairs (or :doc:`automatic repair </features/automatic-repair>`) the
expired history stays on disk. In ``timeout`` mode, a purge's tombstones can
be removed ``gc_grace_seconds`` after the purge, and an expired version once it
has expired and ``gc_grace_seconds`` have passed since its write was executed.
Even then, compaction can remove expired versions only when it compacts them
together with the older SSTables of the same partition. Size-tiered and
incremental compaction can keep expired history on disk long after it expires.
Until it is removed, scans of the latest rows read it too (see
`Performance`_).

Retention
---------

``history_ttl`` sets the time to live of each version, counted from the time
the write that created it is executed, not from its version (timestamp).
``'0'`` keeps versions forever. ``history_ttl`` does not apply
to the latest row.

The TTL of the write also bounds its version. A version expires after
``history_ttl`` or after the TTL of the write, ``USING TTL`` or the table's
``default_time_to_live``, whichever is shorter. ``USING TTL 0`` overrides
``default_time_to_live`` as usual, and then the version gets ``history_ttl``.
The version that a ``DELETE`` adds always gets ``history_ttl``, so that it
does not expire before the versions it follows, as long as ``history_ttl`` is
not lowered.

``TTL()`` of a non-null column of a version returns the time left until the
version expires.

``history_ttl`` can be changed with ``ALTER TABLE`` (see `Schema Changes`_).
The new value applies to versions written afterwards. Existing versions keep the
TTL they were written with. Lowering ``history_ttl`` therefore makes "as of"
answers for older times unreliable: the newer versions expire before the older
ones (see the gaps below).

Because versions expire independently of each other, the history can have
gaps:

* A version expires ``history_ttl`` after its write was executed, not after a
  newer version replaced it. The version of a logical row that has not changed
  for longer than ``history_ttl`` is gone, although it is still the current state,
  and ``ver <= T LIMIT 1`` returns an older version or nothing. "As of"
  reads are reliable for a time ``T`` only if the version in effect at ``T`` was
  written less than ``history_ttl`` ago, or is still the current state. Use the
  recipe in `Reading versions`_.
* A latest row that expires by its TTL leaves no version marked as deleted.
  Older versions that were written without a TTL, or with a longer one, can then
  be returned by ``ver <= T LIMIT 1`` for times after the expiry, as if the row
  still existed. To keep the history consistent, use the same TTL for all the
  writes of a logical row, or ``DELETE`` the row instead of letting it expire.
* A version can expire before an older one when their TTLs differ, for example
  after ``history_ttl`` was lowered or when writes use different TTLs.
  ``ver <= T LIMIT 1`` then returns the older version as if it were the state
  at ``T``. If the version that expired is marked as deleted, the logical row
  looks as if it still existed at ``T``.
* A purge removes versions without a trace.
* Writes can arrive late, for example through hints or repair, or with an older
  ``USING TIMESTAMP``, and add versions in the past. The answer of an "as of"
  read for time ``T`` is final only once such writes for ``T`` can no longer
  arrive. On a table with CDC enabled, CDC limits how old the ``USING
  TIMESTAMP`` of a write can be; see `Interaction with Other Features`_.

Schema Changes
--------------

``ALTER TABLE ... WITH`` can change the table options of a versioned table as
for any other table, except that the compaction strategy cannot be
``TimeWindowCompactionStrategy``. To change ``history_ttl``, repeat the whole
``versioning`` map with the same deleted column:

.. code-block:: cql

   ALTER TABLE ks.prices
       WITH versioning = {'deleted_column': 'deleted', 'history_ttl': '2592000'};

The following changes are rejected:

* enabling versioning on an existing table, or disabling it;
* changing the deleted column;
* adding columns (``ALTER TABLE ... ADD``): every write must set every column,
  so a new column would break all the writers that do not set it yet;
* dropping columns (``ALTER TABLE ... DROP``): the column would disappear from
  every version, too;
* enabling :ref:`per-row TTL <cql-per-row-ttl>` (``ALTER TABLE ... TTL``).

To change the columns of a versioned table, create a new versioned table and
copy the data. Choose the tool by whether the history must be kept:

* Tools that read and write through CQL, such as ``cqlsh COPY``, DSBulk, the
  Spark connector and ScyllaDB Migrator, read like a regular ``SELECT`` and
  therefore copy only the latest rows. Each copied row becomes a single version
  in the new table, with the time of the copy as its version, unless the tool
  preserves write times with ``USING TIMESTAMP``. Leave the deleted column out
  of the copied columns, as writes cannot set it. Tools that write the history rows as they are, such as
  the Java ``sstableloader``, which turns SSTables into CQL writes, fail,
  because writes cannot name a version.
* SSTable-based tools, such as :doc:`backup and restore
  </features/backup-and-restore>`, ``nodetool refresh`` and load-and-stream,
  copy all rows, history included. They need a table with the same schema,
  including the ``versioning`` option.
* To keep the history while changing the columns, replay it. Read the versions
  of each logical row, ``ver < 9223372036854775807``, and write each of them to
  the new table, setting any new columns, with ``USING TIMESTAMP`` set to its
  version: ``DELETE`` for a version with ``deleted = true``, ``INSERT`` for the
  others. Then write the latest row the same way, with ``USING TIMESTAMP`` set
  to its write time. The order of the writes does not matter. The versions get
  their TTL anew, counted from the time of the copy. The replay reproduces a
  logical row only if its newest remaining version is its current state: a
  logical row whose latest row expired by TTL comes back, and the TTL of a
  latest row is not carried over unless the replaying write sets it.

On a table with CDC enabled, writes that preserve write times or replay the
history are rejected when their timestamps are older than CDC accepts (see
`Interaction with Other Features`_). Enable CDC on the new table after the
copy.

Performance
-----------

Writes
~~~~~~

Each write stores two rows, so a versioned table writes about twice as much data
as a table without versioning to the commitlog, memtables and SSTables, and
compaction has twice as much to do. Limits that apply to the size of the
mutations, rather than to the user data, are reached with about half as much
data: for example, the batch size thresholds
(``batch_size_warn_threshold_in_kb`` and ``batch_size_fail_threshold_in_kb``),
and the maximum size of a single write that can be stored as a hint.

Reads
~~~~~

A read of the latest rows that restricts the partition key and every clustering
column except the version column with ``=`` or ``IN`` (a read by full logical
key) reads only the latest rows, and costs the same as in a table without
versioning.

Any other read of the latest rows, such as a read of a whole partition, a range
of logical rows, or the whole table, reads all the versions on the replicas and
filters out the history rows. Such a read reads about ``V + 1`` rows for each
row it returns, where ``V`` is the number of versions per logical row, including
expired versions that are not yet removed (see `Reclaiming disk space`_).
In addition:

* ``LIMIT`` and ``PER PARTITION LIMIT`` are applied after filtering, so the
  replicas read a full page of rows even for ``LIMIT 1``.
* Aggregates over the whole table, such as ``SELECT count(*) FROM ks.prices``,
  are not distributed across the nodes: one coordinator reads all the rows,
  within a single timeout. Consider :ref:`USING TIMEOUT <using-timeout>` or
  counting token ranges separately.

When the version column is the only clustering column (see `Tables keyed by
partition only`_), the latest row is the first row of its partition, and reads
of the latest rows need no filtering, including whole-table aggregates.

To keep reads efficient, read by full logical key where possible, and keep
``history_ttl`` as short as the application allows.

Partition size
~~~~~~~~~~~~~~

All the versions of a logical row are stored in its partition, so a partition
holds about ``K * (V + 1)`` rows, where ``K`` is the number of logical rows in
it. Tablets cannot split a partition, so a partition with many versions stays
on one tablet replica set however large it grows. Size the partitions, and
``history_ttl``, with the history included.

The large partition warnings and :ref:`large data guardrails
<guardrails-large-data>` count the history rows, including expired versions
that are not yet removed. On a table with ``large_data_guardrails_enabled``,
once a partition is over a hard limit every write to it is rejected, including
a purge, until compaction rewrites its SSTables. Use ``BYPASS
LARGE_DATA_GUARDRAILS`` on the ``DELETE`` that purges its history.

Compaction
~~~~~~~~~~

Versioned tables cannot use ``TimeWindowCompactionStrategy``. Each time window
holds latest rows of long-lived logical rows, and windows are not compacted
together, so overwritten latest rows and expired versions would never be
removed. Use another :doc:`compaction strategy </cql/compaction>`.

Interaction with Other Features
-------------------------------

.. list-table::
   :widths: 25 75
   :header-rows: 1

   * - Feature
     - Behavior with a versioned table
   * - :doc:`Change Data Capture </features/cdc/index>`
     - Can be enabled. The CDC log gets both rows of each write, the latest row and
       the version. Each log row carries the key of the base row, the version
       column included. The latest row is logged as in a table without
       versioning: ``INSERT`` as an insert (``cdc$operation = 2``), ``UPDATE`` as
       an update (``1``) and ``DELETE`` as a row deletion (``3``). The version
       always has a row marker, so it is logged as an insert whatever the write,
       with the deleted column set to ``true`` for a ``DELETE``. Consumers that
       want the current state, or the ``INSERT``, ``UPDATE`` and ``DELETE``
       writes of logical rows, should keep only the rows with version
       ``9223372036854775807``; otherwise every ``DELETE`` also shows up as an
       insert. This filter does not see purges: a purge of a whole partition is
       logged as a partition deletion (``4``), which has no version, and a purge
       of a range as a range deletion, a start bound (``5`` or ``6``) and an end
       bound (``7`` or ``8``), each with only the clustering columns the bound
       names. As the version column is in descending order, the filter keeps
       only the start bound of ``ver <= 9223372036854775807``, and also the
       exclusive start bound of ``ver < 9223372036854775807``, which keeps the
       latest row. A consumer that tracks the current state must also handle
       the partition and range deletion rows. The expiry of versions does not
       appear in the log.

       The log is at least twice as large as for a table without versioning.
       When ``history_ttl`` is not ``'0'``, a write without a TTL that sets
       columns to ``null`` adds a third log row: the ``null`` cells have no TTL,
       so CDC logs them apart from the rest of the version, as an update.

       CDC rejects a write whose timestamp is too far in the past with an error
       about a stream "from the past". In a tablets-based keyspace, the oldest
       timestamp accepted is 5 seconds before CDC was enabled on the table, or
       later after old CDC streams of the table are removed. In a vnode-based
       keyspace, a write more than 5 seconds in the past must belong to the
       current :doc:`CDC generation </features/cdc/cdc-stream-changes>`, which
       changes when a node joins the cluster. So writes with an older ``USING
       TIMESTAMP`` can add versions in the past only within these limits; see
       also `Schema Changes`_.
   * - Secondary indexes and materialized views
     - Not supported: ``CREATE INDEX`` and ``CREATE MATERIALIZED VIEW`` on a
       versioned table are rejected, as they would index the history rows as
       data.
   * - :doc:`Lightweight transactions </features/lwt>`
     - Not supported: conditional writes are rejected.
   * - Counters, static columns, and non-frozen collections and user-defined
       types
     - Not supported. Frozen collections and user-defined types are supported.
   * - :ref:`Per-row TTL <cql-per-row-ttl>`
     - Not supported. Regular TTL (``USING TTL`` and ``default_time_to_live``)
       is supported; see `Retention`_.
   * - :ref:`Strongly consistent keyspaces <consistency-option>`
     - Not supported.
   * - ``logstor`` storage engine
     - Not supported, as it does not allow clustering columns.
   * - ``TimeWindowCompactionStrategy``
     - Not supported; see `Compaction`_.
   * - Drivers, object mappers and connectors
     - Every write must bind every column. Disable options that leave ``null``
       or unset values out of a write, such as a "do not set nulls" saving
       strategy of an object mapper or ``ignoreNulls`` in a Spark connector, and
       do not let the mapper write the deleted column. Use client-side
       timestamps; see `Versions and write timestamps`_.
   * - Export, backup and restore
     - CQL-based tools copy only the latest rows; SSTable-based tools copy the
       history too. See `Schema Changes`_.
   * - ``DESCRIBE``
     - ``DESCRIBE TABLE`` and ``DESCRIBE SCHEMA`` print the ``versioning``
       option, and so does the ``schema.cql`` file of a snapshot. Recreate a
       versioned table from this output. A table created without the option,
       for example from a schema that a tool built from driver metadata, is a
       regular table: its reads return the latest rows and the history rows
       alike. Running the output on a cluster that does not support row
       versioning fails.
   * - Consistency levels and read repair
     - The latest row and the version of a write are written together, but a
       read repairs only the rows it reads: a read of the latest row by full
       logical key does not repair the versions. Read versions at ``QUORUM`` or
       ``LOCAL_QUORUM``, and run repair regularly; a version read at ``ONE`` can
       miss versions that a replica did not receive.
   * - Permissions
     - ``SELECT`` permission on the table covers its history: there is no
       separate permission for reading versions. To erase data, purge it; see
       `Purging`_.

Monitoring
----------

Reads of the latest rows that need filtering (see `Reads`_) have their own
metrics:

.. list-table::
   :widths: 45 55
   :header-rows: 1

   * - Metric
     - Description
   * - ``scylla_cql_select_versioned_latest_scans``
     - The number of ``SELECT`` executions that read the latest rows of a
       versioned table and need filtering. Reads by full logical key that
       filter no other column, and reads of versions, are not counted.
   * - ``scylla_cql_versioned_latest_scan_rows_read_total``
     - The number of rows, history rows included, read by these executions.
   * - ``scylla_cql_versioned_latest_scan_rows_matched_total``
     - The number of rows read by these executions and returned, that is, the
       latest rows that also match the user's restrictions.

The ratio of rows read to rows matched shows the read amplification of these
reads, about ``V + 1``. The counters see only the live rows that the replicas
return, so expired versions that are not yet removed are not in the ratio, and
it understates the work of the replicas. The user's restrictions on other
columns also lower the matched count. These reads are also counted by the
general filtering metrics, ``scylla_cql_filtered_read_requests``,
``scylla_cql_filtered_rows_read_total`` and
``scylla_cql_filtered_rows_matched_total``, and by
``scylla_cql_select_partition_range_scan``, even when they read a single
partition.

Per-table metrics show the cost of writes: for a versioned table,
``scylla_column_family_memtable_row_writes`` grows about twice as fast as
``scylla_column_family_memtable_partition_writes``. ``system.large_partitions``
and the table's disk space metrics show the size of the history.

Upgrades and Rollback
---------------------

The ``versioning`` option is gated by the ``ROW_VERSIONING`` cluster feature,
which is enabled once all the nodes in the cluster support it. Until then,
``CREATE TABLE`` with the ``versioning`` option is rejected. Row versioning
changes neither the SSTable format nor the protocol between nodes, as versions
are stored as ordinary rows.

As with any cluster feature, once ``ROW_VERSIONING`` is enabled the cluster
cannot be rolled back to a version that does not support it, even if no table
uses versioning. A schema with versioned tables cannot be restored on such a
cluster.
