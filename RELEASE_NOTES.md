# Datalake Foundation Release Notes

## v1.8.1

This release makes `move_keys` work for Historic too, and makes `false` mean the same in every load: a key has its own row in each partition. **Read this before you load several administrations into one table, and check your connections for `move_keys` before you upgrade.**

Coming from a version before 1.8.0? The [notes of v1.8.0](#v180) apply as well.

### Check tables with overlapping numbers

A partition divides a table, for example per year or per administration. It does not have to be part of the `businesskey`.

When the same number is a different record in another administration, and the administration is a `partition` but not a `businesskey`, the default (`true`) takes rows away. A number that has no row yet in its own administration takes the row of the other one: Merge overwrites it, Historic closes it. When there is one such row, the load succeeds without a warning. This is how Merge and Historic have worked since 1.8.0, and in 1.8.0 Historic had no setting to prevent it. That is the reason for this release.

Set `move_keys` to `false` on such entities:

```json
{
  "id": 2,
  "name": "customer",
  "processtype": "historic",
  "columns": [
    {"name": "customer_id", "fieldroles": ["businesskey"]},
    {"name": "administration", "fieldroles": ["partition"]}
  ],
  "settings": {
    "move_keys": false
  }
}
```

### `move_keys` for Merge and Historic

`move_keys` is a boolean, default `true`, on the entity or the connection. The entity value wins.

- **`true`**: the row of a key that arrives in another partition moves along. Use it when a key is one record in the whole table.
- **`false`**: a row is the key plus the values of all partition columns. A load only changes the row in its own partition. Use it when the same number in another administration is another record, or when administrations are loaded into one table at the same time. When a key really changes partition, its old row stays.
- An empty partition value (null, or an empty string) is a partition of its own.
- Another value than `true` or `false` makes the load fail before anything is written, now for Historic too.

What to know when you use `false`:

- **Merge:** a key no longer moves between the partitions of one slice either. It gets a second row. In 1.8.0 it still moved.
- **Delete records:** fill the partition columns. An empty one matches every value within the partitions of the slice. When the whole slice leaves the column empty, only the empty partition is searched: rows in other partitions are not deleted and the load logs a warning.
- **Overlapping numbers in one slice:** a primary key that the library builds can occur only once in a slice, also across partitions. Otherwise the load fails on duplicate keys. Load such administrations in separate slices. A primary key that the source delivers can occur in several partitions of one slice.
- **Loads at the same time:** loads of different partitions can write to the same table at the same time. With `delete_missing` they can still fail with a `ConcurrentAppendException`, as in earlier versions. Run those one after the other, or run the failed load again.

See [The `move_keys` setting](docs/processing/PROCESSING_STRATEGIES.md#the-move_keys-setting) for the rules.

### Log and error messages

- Merge and Historic log it when they look for keys in other partitions: `Checked for keys outside the partitions of the slice in <ms> ms, <n> key(s) move.` A number above 0 on a table where keys should not move is a reason to check `move_keys`.
- Merge stops sooner when a key would move but has more than one row in other partitions. The message of `RepeatedKeyException` can now start with `At least one key of the slice has no row in the partitions of the slice and more than one row outside them` instead of a number of keys.

### Migration notes

| Topic | Action required |
|---|---|
| **`move_keys` on a connection** | In 1.8.0 Historic ignored it. It now also applies to the Historic entities of that connection. Where their keys do have to move, set `"move_keys": true` on the entity. |
| **Invalid values of `move_keys`** | Historic loads now fail on them. Use `true` or `false`. |
| **Historic tables with overlapping numbers per administration** | Upgrade and set `"move_keys": false` before the next load. You can set it before the upgrade, but 1.8.0 ignores it for Historic. |
| **Rows that already moved** | The setting does not bring them back. Load a slice with all records of the administration that lost rows, after you set `move_keys` to `false`. |
| **Merge entities with `move_keys` set to `false`** | Keys no longer move between the partitions of one slice. Check slices with several partitions, and fill the partition columns in delete records. |
| **First Historic load on a table of a version before 1.8.0** | It converts the source hash once and reads the whole table. Do not run other loads on that table meanwhile, also not of other partitions. |
| **Log monitoring** | If you match on the number of keys in the message of `RepeatedKeyException`, allow for the new text. |

---

## v1.8.0

This release changes how `SourceHash` is calculated, Merge no longer writes unchanged rows and moves keys that change partition, and a Historic load is written in one commit. No setting or script is needed to move existing tables, except for Merge entities that [keep a row per partition](#merge-moves-keys-that-change-partition). **Read the migration notes before you upgrade: you cannot go back to an earlier version.**

### New source hash

The old hash joined all values as text and skipped empty ones, so that different rows could get the same hash and a change went unnoticed. For example, a value that moved from one column to the next was not seen. The new hash keeps track of which column each value belongs to.

- The value is now `x1:` followed by 16 hexadecimal characters.
- It describes the values as the Silver table stores them. A difference that disappears when a value is converted to the data type of the column is no change.
- The hash itself no longer depends on ANSI mode or the session time zone.
- A new column that is still empty, or another column order, does not change it.
- A `SourceHash` delivered by the source is left as it is.

See [Change Detection](docs/processing/PROCESSING_STRATEGIES.md#change-detection) for the details.

### Merge leaves unchanged rows alone

Merge now only writes rows that change. There is no setting for this.

- An unchanged row is not written. All its columns, `lastSeen` included, stay as they are. `lastSeen` now means the time a row was last written. The column keeps its name.
- A deleted row that is delivered again as not deleted is restored, also when its content did not change. Before, it stayed deleted.
- A delete record for a row that is already deleted changes nothing.
- Unchanged rows no longer appear in Change Data Feed.
- Without deletion vectors, Delta may still rewrite files that hold matched rows, so the gain in load time varies.

See [Merge Strategy](docs/processing/PROCESSING_STRATEGIES.md#merge-strategy) for the rules.

### Merge moves keys that change partition

This applies to Merge entities with a `partition` column, when the source delivers the primary key or at least one partition column is not a `businesskey`.

- A key that arrives in another partition has its row updated and moved there. Before, a second row was added.
- A delete record with only the key, and an empty partition column, now marks the row in its own partition. Before, it was lost without a message.
- A delivered primary key that occurs more than once in the slice, while its row is in another partition, makes the load fail.
- Loads with new keys also read the key column of the other partitions. Many moved keys make a load clearly slower.

**If a Merge entity keeps a row per partition**, for example per load date or snapshot date, set `"move_keys": false` on it **before** you upgrade. No reload is needed. Without it, a key with exactly one earlier row is moved to the new partition, and that row is gone from the current table version. A key with more than one row elsewhere stops the load, but that does not protect keys with one row. For a new table, making the partition column a `businesskey` is the cleaner choice.

- New setting `move_keys` (boolean, default `true`), on the entity or connection, for Merge only. With `false`, Merge only looks in the partitions of the slice, as before. See [The `move_keys` setting](docs/processing/PROCESSING_STRATEGIES.md#the-move_keys-setting).
- A load stops with `RepeatedKeyException`, and writes nothing, when a key would move but has more than one row outside the partitions of the slice.

Keys that moved before the upgrade can have a row in more than one partition. These rows are not removed, and they make a load stop when such a key arrives in yet another partition. Remove the outdated rows, found with the Merge query under [Empty and special partition values](#empty-and-special-partition-values), or set `move_keys` to `false`.

See [Moved Keys in Merge](docs/processing/PROCESSING_STRATEGIES.md#moved-keys-in-merge) for the rules and the known limits.

### Historic loads are one commit

Closing old versions, adding new ones and marking deletes used to take separate steps. They now happen in one commit: all of it is written, or nothing. The one-time conversion of the source hash is still a commit of its own.

- A load with nothing to change writes no commit, also when the same slice is loaded again with the same `processing.time`.
- A key that moves to another partition gets its old version closed and one new version added. Before, both stayed current.
- A key with more than one current row is repaired when it arrives in a slice again: its current rows in the partitions of the slice are closed, one new version is added and a warning is logged.
- A load that meets changes of another load on the same keys stops with `ConcurrentLoadException` and writes nothing.
- A delivered primary key that occurs more than once in the slice, while the table already has it, fails with `DuplicateBusinesskeyException`.
- A delivered key is compared in the data type of the key column in the table.
- Without schema evolution, a new column or nested field in the slice is left out. A missing column or nested field makes the load fail before anything is written. Data types that differ are converted to those of the table where Delta allows it.

See [Historic Strategy](docs/processing/PROCESSING_STRATEGIES.md#historic-strategy-scd-type-2) for the rules and the known limits.

### Empty and special partition values

This applies to Merge and Historic entities with `partition` columns.

- A row with an empty partition value (null, or an empty string, which is stored as null) was not found again on the next load, so every load that delivered it added another copy. It is now matched like any other row.
- Partition values with a quote or a backslash made the load fail or miss rows. They now work.
- Partition values in the slice are compared in the data type of the partition column in the Silver table. With Merge, for example, the text `07` matches the integer partition `7`.
- With `delete_missing`, rows with an empty partition value are now checked when the slice holds rows with an empty partition value. Rows that are missing there are marked as deleted. Before, they were never marked.

**Copies that earlier versions stored are not removed.** To find them, run the query for the strategy of the entity. Replace `silver.customer` with your table, `PK_customer` with `PK_<destination>` and `dlf_` with your system field prefix.

```sql
-- Merge: primary keys with more than one row
SELECT PK_customer, COUNT(*) AS copies
FROM silver.customer
GROUP BY PK_customer
HAVING COUNT(*) > 1;

-- Historic: primary keys with more than one current row
SELECT PK_customer, COUNT(*) AS copies
FROM silver.customer
WHERE dlf_IsCurrent = true
GROUP BY PK_customer
HAVING COUNT(*) > 1;
```

With Merge, copies stay until you remove them. A later change is applied to the copies in the partitions of the slice. When those hold none, see [Merge moves keys that change partition](#merge-moves-keys-that-change-partition). Historic repairs a key when it arrives in a slice again, see [More Than One Current Row](docs/processing/PROCESSING_STRATEGIES.md#more-than-one-current-row). Copies of keys that do not arrive again stay.

### Existing tables

- **Historic** converts all current versions once, during the first load after the upgrade, without adding versions. Closed versions keep the old hash. The table then carries the property `datalakefoundation.sourceHash`.
- **Merge** converts nothing up front. A row in a slice with an old hash is updated as a changed row.
- **Full** writes the new hash.

### Migration notes

| Topic | Action required |
|---|---|
| **All jobs that write the same table** | Upgrade them at the same time. There is no way back: an earlier version sees every converted row as changed. Merge then rewrites those rows and Historic adds extra versions. |
| **First Historic load after the upgrade** | It rewrites all current rows once. In a test with 20 million rows it took about two and a half minutes instead of about 40 seconds, and the time grows with the size of the table. Plan it, and do not run other loads on the same table meanwhile: they can fail on a conflict. |
| **Change Data Feed** | The Historic conversion shows every current row once as an update. Check consumers of the feed. |
| **`source_filename` in Merge** | A row with an old hash and unchanged content gets the name of the new slice file one time. When the source delivers the `metadata` system column, that value is replaced once too. |
| **Changes that were missed earlier** | Rows in a slice for which an earlier version missed a change are updated now, and Historic adds a new version of them. |
| **Missing columns** | With Delta schema evolution on, a column that is missing from the slice gives a row that holds a value there one new Historic version. With it off the load fails. |
| **`lastSeen` in Merge** | It no longer moves for unchanged rows. Change models and checks that use it as "last delivered", for example to find rows that the source no longer sends. |
| **Soft-deleted rows** | Merge restores a deleted row when a slice delivers it as not deleted, also when nothing else changed. Loading an old slice again can bring back a row that was rightly deleted later. |
| **Merge metrics** | `updated` now counts only rows that really changed, restored rows included, and `unchanged` counts the rows that needed no change. Update dashboards and alerts that expect `updated` to hold every matched row. |
| **Historic metrics** | On a load into an existing table, `inserted` could be negative and `unchanged` included new and changed rows. Both are right now. `deleted` was always 0 and now counts the rows marked by `delete_missing`. Check dashboards and alerts that use these numbers. |
| **Rows with an empty hash** | Earlier versions never updated them. Merge now updates them. The one-time Historic conversion fills the hash without adding a version. On a table that already carries the property `datalakefoundation.sourceHash`, an empty hash counts as a change and Historic adds one version. |
| **Fewer changes than before** | Columns that the library fills itself, such as the primary key and `lastSeen`, no longer count, also when the source delivers a column with that name. A source that starts delivering `deleted` only changes the rows where it is true. |
| **Models that use `SourceHash`** | They see other values. |
| **Stream entities**¹ | They keep the old hash until the stream plugin is updated. Do not let a stream entity and a Merge or Historic entity of this version write the same table. |
| **Moving an entity from Merge or Historic to `stream`**¹ | With a stream plugin that is not updated, converted rows count as changed. Update the plugin first. |
| **Merge entities with a row per partition** | Set `"move_keys": false` before you upgrade. Without it, a key with one earlier row moves. See [Merge moves keys that change partition](#merge-moves-keys-that-change-partition). |
| **Merge keys that moved to another partition before** | Their extra rows make a load stop with `RepeatedKeyException` when the key arrives in a new partition. Remove the outdated rows with the help of the Merge query above, or set `move_keys` to `false`. |
| **Partitioned Merge and Historic tables** | Check for copies of rows with an empty partition value and remove them. See [Empty and special partition values](#empty-and-special-partition-values). |
| **Historic keys that moved to another partition before** | They can have a current row in both partitions. Find them with the Historic query above. A load only repairs them when its slice holds both partitions, see [More Than One Current Row](docs/processing/PROCESSING_STRATEGIES.md#more-than-one-current-row). |
| **Retries of Historic loads** | Retry on `ConcurrentLoadException` as well as on Delta's concurrency errors. |
| **Delivered primary keys** | Check for Historic entities whose source changed the type of its key, for example from text to number. Keys that are written differently no longer match. |
| **`delete_missing` with empty partition values** | The first loads after the upgrade can mark rows as deleted that were never marked before. |

¹ Streaming is an enterprise feature that is installed separately and is not part of this library. Contact Rucal Data Solutions at support@rucal.nl if you need it.

---

## v1.7.5

This is an interim release. It makes loads safer, but it also changes behavior: some loads that used to overwrite data now fail. Read the migration notes before you upgrade.

The way source hashes are calculated does not change in this release. A later release (1.8.0 or 2.0.0) is planned to change it, together with an automatic migration of existing tables.

### Full load no longer overwrites data with an empty slice

A `full` load that receives an empty slice (no rows, or a slice that is missing) now refuses to overwrite a destination that still holds rows. The run fails with `EmptyFullLoadException`, which names the entity, the slice and the destination. Nothing is written and the watermark is not advanced.

- **New setting `allow_empty_full_load`** (boolean, default `false`), configurable on the connection or the entity. The entity value wins. When enabled, the load succeeds and a warning is logged: an unpartitioned destination is overwritten with 0 rows, a partitioned destination keeps its rows because an empty slice contains no partitions to replace. A value that is not a valid boolean counts as `false`.
- **First run or empty destination:** an empty table is written. For an entity with `partition` columns it is now partitioned; before, it was created without partitions, or the load failed in a Unity Catalog schema with automatic liquid clustering.
- **Merge and Historic:** unchanged. On an existing destination an empty slice is a no-op. On a first run they behave as a full load and create an empty table. They ignore `allow_empty_full_load`.
- **Log message:** the warning for an empty slice now reads `Slice '<name>' not found or empty`.

### Migration notes

| Topic | Action required |
|---|---|
| **Entities whose source can legitimately be empty** | Full loads of these entities will start failing once the destination holds rows. Set `allow_empty_full_load` to `true` on the entity or its connection to keep the previous behavior. |
| **Destinations that are existing non-Delta tables or views** | Runs against these destinations will fail. Drop or migrate the table to Delta, drop the view, or point the entity at a different destination. |
| **Log monitoring** | If you alert on the old message `Slice contains no data (RowCount=0)`, update it to `Slice '<name>' not found or empty`. |
| **Tables created from an empty first slice** | Earlier versions created these without partitions, also for entities with `partition` columns. Recreate such tables to get them partitioned. Until then full loads of them fail with `PartitionMismatchException`, while merge and historic keep loading them unpartitioned. |
| **Liquid clustering and partitioning** | No configuration changes are needed. |
| **Moving to Databricks Runtime 17.3 or Spark 4** | Decide on `spark.sql.ansi.enabled` before the first load. See [ANSI mode](#ansi-mode-when-moving-to-databricks-runtime-173). |

### ANSI mode when moving to Databricks Runtime 17.3

Spark 4, and with it Databricks Runtime 17.3, enables ANSI mode by default. Databricks Runtime 16.4 clusters have it off by default. This is a runtime setting, not a change in this release, but it affects existing Silver tables:

> From 1.8.0 on, a change of ANSI mode no longer changes source hashes. The other points below still apply.

- **Source hashes can change.** Some decimals are written differently as text. Zero in a `decimal(38,18)` column was `0E-18` and becomes `0.000000000000000000`. Rows with such values get a different `SourceHash`, although the data is the same. The first time such a row is in a slice again, **Historic** adds a new version of it and **Merge** updates it.
- **Primary keys can change.** The same applies to a decimal column with the `businesskey` role. A row with such a value in its key is no longer recognized: **Merge** and **Historic** insert it a second time next to the existing row.
- **Loads can fail on values that do not fit.** A value that cannot be converted to the configured `datatype` used to become `NULL` or a wrong number without a message. With ANSI mode the load fails, for example with `CAST_INVALID_INPUT` or `CAST_OVERFLOW`, and nothing is written.
- **Expressions can fail.** Calculated columns and transformations that divide by zero or convert invalid text now fail instead of returning `NULL`. Use `try_divide` or `try_cast` where `NULL` is the intended result.

To keep ANSI mode off, set this in the Spark config of the cluster or job:

```
spark.sql.ansi.enabled false
```

Set it before the first load on the new runtime. If you already load your tables with ANSI mode on, for example with 1.6 or 1.7 on Databricks Runtime 17.3, leave it on. Switching it off changes the hashes and keys back.

### Existing non-Delta catalog tables are no longer overwritten

When the destination is a catalog table that already exists but is not a Delta table, every processing type (`full`, `merge` and `historic`) now fails with `NotADeltaTableException`. The message says the destination exists but is not a Delta table and that nothing was written. Before, `full` overwrote such a table, and `merge` and `historic` treated it as a first run and overwrote it as well. A view counts as such a destination too. Path destinations are unchanged.

### Loads into liquid clustered schemas

The first load of an unpartitioned entity into a new Unity Catalog schema with automatic liquid clustering failed. It now works without extra settings. A new table for an entity with `partition` columns is created there as a normal partitioned table.

- **What a full load replaces:** the whole table when neither the entity nor the existing table is partitioned, otherwise only the partitions present in the slice. This no longer depends on the session setting for partition overwrite, and also applies to the first run of Merge and Historic.
- **Partition mismatch:** adding a `partition` role to an entity whose table already exists unpartitioned or clustered makes a full load fail with `PartitionMismatchException`. Nothing is written. Remove the role, or recreate the table so that it is partitioned.

---

## v1.7.0

### Return value of `Process()`

`Process()` now returns `Option[StreamingQuery]` instead of `Unit`. Full, Merge and Historic return `None`. Existing code works without modification.

### Migration notes

| Topic | Action required |
|---|---|
| **Existing batch code** | No changes required. |
| **Return type** | If you capture the return value of `Process()`, update your types from `Unit` to `Option[StreamingQuery]`. |

---

## v1.6.2

- **Processing duration metrics** — `ProcessingSummary` now includes a `durationMs` field tracking wall-clock processing time. All three strategies (Full, Merge, Historic) report it. Emitted as `duration_ms` in structured log output.

---

## v1.6.1

- **Hadoop FileSystem for metadata loading** — `JsonMetadataSettings` and `JsonFolderMetadataSettings` now use Hadoop `FileSystem` API instead of `java.io.File`, enabling metadata loading from cloud storage (ABFSS, S3, GCS), Databricks volumes and Microsoft Fabric Files
- **CI/CD pipeline** — automated release workflow: version-gated Maven Central publishing (GPG-signed), GitHub Release creation with JAR artifacts, and wiki sync from `docs/`.
- **README updates**

---

## v1.6.0

### Platform upgrades

- **Spark 4.0.0** — upgraded from Spark 3.5.2.
- **Scala 2.13 only** — dropped Scala 2.12 cross-compilation target.
- **Delta Lake 4.0** — `merge.execute()` now returns a metrics DataFrame directly; all strategies consume it.
- **Removed `enableHiveSupport()`** from all `SparkSession.builder()` calls for Spark Connect / Databricks compatibility.

### Structured logging

The logging subsystem has been redesigned from the ground up.

- **`ProcessingSummary`** — every processing strategy (Full, Merge, Historic) emits structured metrics at the end of each run: `records_in_slice`, `inserted`, `updated`, `deleted`, `unchanged`, `touched`.
- **`TableAppender`** (new) — logs can now be written to a Unity Catalog Delta table in addition to Parquet files. Configurable via `log_appender_type` (`table` | `parquet`) and `log_output` in the environment.
- **Async logging** — all log appenders are wrapped in an `AsyncAppender` with a 1024-event ring buffer to avoid blocking processing.
- **Run ID** — each session is tagged with a UUID `run_id` propagated to every log entry for end-to-end traceability.
- **Structured context data** — `DatalakeLogManager.withData()` attaches arbitrary JSON payloads (e.g., entity metadata, stack traces) to log events via Log4j `ThreadContext`.
- **Graceful shutdown** — a `SparkListener` and JVM shutdown hook ensure the log buffer is flushed before the session ends.
- **`println` eliminated** — Watermark expression errors and schema diff output now go through Log4j instead of stdout.
- **Noisy log suppression** — Spark parser cache, SparkSession Connect warnings, and Databricks edge config messages are suppressed at `WARN`/`ERROR` level.

### Reliability and data safety

- **`isFirstRun` hardened** — permission, network, or catalog errors during first-run detection now raise a clear error instead of silently falling back to a full overwrite. This prevents accidental data loss.
- **Calculated column failures now raise a clear error** — a failing expression in calculated columns throws an error instead of logging and continuing with a broken DataFrame.

### Processing metrics improvements

- **Merge** — derives `inserted` / `updated` / `deleted` directly from Delta Lake merge results, improving performance.
- **Historic** — computes `unchanged` from source-to-target comparison, guaranteeing the identity `inserted + updated + unchanged = recordCount`.
- **Full** — reports `inserted = recordCount`.

### New features

- **Entity connection groups** — entities can now carry an optional `connectiongroup` field. A new `EntityConnectionGroup` class and `Metadata.getEntities(connectionGroup)` query enable batch-processing entities by connection group.
- **Entity `toJson`** — `Entity` now exposes a `toJson` method for structured logging and diagnostics.

### Documentation

New documentation added:

- [Entity Configuration](docs/configuration/ENTITY_CONFIGURATION.md)
- [Metadata Sources](docs/configuration/METADATA_SOURCES.md)
- [Processing Strategies](docs/processing/PROCESSING_STRATEGIES.md)
- [Watermarks](docs/processing/WATERMARKS.md)
- [Delete Inference](docs/processing/DELETE_INFERENCE.md)
- [IO Output Modes](docs/outputs/IO_OUTPUT_MODES.md)

### Migration notes

| Topic | Action required |
|---|---|
| **Spark version** | Upgrade your cluster to Spark 4.0.0. |
| **Scala version** | Rebuild all dependent JARs for Scala 2.13. Scala 2.12 is no longer supported. |
| **Logging output** | If you previously relied on `dlf_log` output, no action needed (still the default). To use the new table appender, set `log_appender_type` to `table` and `log_output` to a catalog table name in your environment configuration. |
| **Error handling** | Calculated column failures now throw instead of being silently ignored. Review your entity column expressions to ensure they are valid. |
| **First-run detection** | Permission or catalog errors during table-existence checks now throw instead of falling back to a full load. Ensure your service principal has read access to the silver catalog/paths. |

---

## v1.5.1

Initial tracked release on `main`. Spark 3.5.2, Scala 2.12 + 2.13 cross-build. Includes Merge, Historic, and Full processing strategies with JSON, SQL Server, and directory-based metadata sources.
