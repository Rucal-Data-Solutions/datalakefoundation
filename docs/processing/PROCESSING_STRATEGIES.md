# Processing Strategies

Datalake Foundation provides three processing strategies for moving data from bronze to silver layer. This document explains each strategy, when to use it, and how it behaves.

## Overview

| Strategy | Use Case | Behavior |
|----------|----------|----------|
| **Full** | Initial loads, complete refreshes | Overwrites the silver table, or only the partitions present in the slice when partitioned |
| **Merge** | Incremental delta processing | Upserts based on primary key and source hash |
| **Historic** | SCD Type 2 tracking | Maintains version history with temporal columns |

> **Streaming:** continuous ingestion with Spark Structured Streaming is an enterprise feature that is installed separately and is not part of this library. Contact Rucal Data Solutions at support@rucal.nl if you need it.

## Common Processing Pipeline

All strategies share a common transformation pipeline before writing:

1. **Inject transformations** - Apply custom expressions from entity config
2. **Add calculated columns** - Create derived columns with expressions
3. **Add temporal columns** - ValidFrom, ValidTo, IsCurrent (Historic only)
4. **Add filename column** - Track source slice file
5. **Generate primary key** - Hash of business key columns
6. **Cast columns** - Convert to target data types
7. **Rename columns** - Apply column name mappings
8. **Add deleted flag** - Soft-delete tracking column
9. **Add lastSeen timestamp** - Stored when a row is written
10. **Normalize column names** - Standardize naming format
11. **Compute source hash** - A hash over the content of each row, in the data types of the Silver table, see [Change Detection](#change-detection)
12. **Cache DataFrame** - Cache the result for reuse during processing

## Change Detection

Merge and Historic decide with the column `{prefix}SourceHash` whether a row changed. Full writes it.

### Format

The value is `x1:` followed by 16 hexadecimal characters, for example `x1:6cd60be5bfcb3984`. It describes the values as the Silver table stores them: after transformations, calculated columns, data types and column names are applied.

It does not cover the primary key, `SourceHash`, `lastSeen`, `source_filename`, `metadata` and, for Historic, `ValidFrom`, `ValidTo` and `IsCurrent` (all with the system field prefix). `deleted` only counts when it is true. All other columns count, also when you configure no system field prefix.

| Situation | Counts as a change |
|-----------|--------------------|
| A value moves from one column to another, or an empty text replaces a missing value | Yes |
| A new column or nested field that is empty (null) in a row | No |
| Other column order, or other letter case in a column name | No |
| Fields of a nested structure in another order | No |
| `0.0` becomes `-0.0` in a floating point column | No, the two are equal. Inside a nested structure, array or map it is a change |
| A difference that disappears when the value is converted to the data type of the Silver column, such as `'005'` in an integer column or more decimals than the column keeps | No |
| A value that the Silver column cannot hold | Yes, and the load fails when it writes the row. With `spark.sql.storeAssignmentPolicy` set to `LEGACY`, an empty (null) value is stored instead, and the row counts as changed once |
| Letter case changes in text with a case-insensitive collation | Yes |
| A new column while Delta schema evolution is off | No. The column is not stored |
| A column or nested field that holds a value in Silver is missing from the slice | Yes, once. Historic gives the row one new version without the value |

The hash itself does not depend on ANSI mode or the time zone of the session. Data types, calculated columns and transformations can give another value under another setting, and that is a change.

A `SourceHash` column delivered by the source is stored and compared as it is.

An empty stored hash counts as a change for Merge. The one-time Historic conversion fills it without adding a version. On a table that already carries the [table property](#table-property), it counts as a change and Historic adds one version.

### Tables written by earlier versions

Earlier versions stored a 64 character hash. No setting or script is needed to move to the new one. There is no way back: see the [release notes](../../RELEASE_NOTES.md#v180).

**Merge** does not convert anything up front. A row in a slice that still has an old hash counts as changed and is updated. A row with the same content therefore gets the name of the new slice file in `source_filename` this one time. When the source delivers the `metadata` system column, that value is replaced once too. Rows that are in no slice keep the old hash.

**Historic** converts the table during its first load after the upgrade, before it processes the slice. Every current version gets the new hash, calculated from the values stored in the Silver table. The conversion is a commit of its own. It adds no versions, and `ValidFrom`, `ValidTo`, `IsCurrent` and `lastSeen` stay as they are. Closed versions keep the old hash. The slice is then processed as usual, so a real change gives a new version, also a change that an earlier version missed.

- A load with an empty slice converts nothing.
- A current row that is marked as deleted is restored when the slice delivers it as not deleted.
- If an earlier version writes to the table afterwards, the next load that has one of those rows in its slice logs a warning, converts the current versions again and continues.
- A `SourceHash` delivered by the source is never converted.

**Full** always writes the new hash.

### Table property

Historic records on the Silver table that it holds the new hash, in the table property `datalakefoundation.sourceHash` with the value `x1`. It is set after the conversion and after the first load of a new table. It is not set when the source delivers the hash, by a Full or Merge entity, or after a load of an empty slice.

- Do not change the property. A value that this version does not know makes a Historic load fail before it reads the slice, and nothing is written. Upgrade the library.
- When the property is lost, for example because the table was recreated, the next load sets it again. Rows that already have the new hash are not rewritten.
- When the property cannot be set, the load logs a warning and continues. The next load tries again.

## Full Strategy

The simplest strategy - overwrites the silver table with the contents of the slice.

### Configuration

```json
{
  "id": 1,
  "name": "reference_data",
  "processtype": "full",
  ...
}
```

### Behavior

1. Reads the source parquet slice from bronze layer
2. Applies the transformation pipeline
3. Writes to silver using `SaveMode.Overwrite`
4. Replaces the whole table, or only the partitions present in the slice when partitioned (see [Partition Handling](#partition-handling))

### When to Use

- Initial data loads
- Reference/dimension tables that are small and fully refreshed
- Recovery scenarios requiring complete reload
- Tables without incremental change tracking

### Usage

```scala
val processing = new Processing(entity, "2025-07-01-slice.parquet")
processing.Process(Full)
// or
processing.Process() // Uses entity's configured processtype
```

### Partition Handling

A full load replaces the whole table when neither the entity nor the existing table is partitioned.

When the entity has a `partition` column, or the existing table is still partitioned, only the partitions present in the source slice are replaced. Removing the `partition` role from an entity does not repartition or empty the existing table.

The choice is made for each load and does not depend on the session setting for partition overwrite. It also applies to the first run of Merge and Historic, which is a full load. No configuration is needed.

Example for a partitioned table:

```
Source slice contains: year=2024, year=2025
Silver table has: year=2023, year=2024, year=2025

Result: year=2024 and year=2025 are replaced
        year=2023 is preserved
```

#### Partitioning and liquid clustering

Partitioning and liquid clustering cannot be combined on one table. New Unity Catalog schemas with automatic liquid clustering need no extra settings:

- An entity without `partition` columns loads as usual.
- A new table for an entity with `partition` columns is created as a normal partitioned table. The schema default does not need to be turned off.

Adding a `partition` role to an entity whose table already exists unpartitioned or clustered makes a full load fail with `PartitionMismatchException`. Nothing is written. Either remove the role, or recreate the table so that it is partitioned.

### Empty slices

A slice without rows is treated differently from a slice with data, because a full load would wipe the silver table:

| Situation | Result |
|-----------|--------|
| Destination does not exist yet (first run) | An empty table is created |
| Destination exists but holds no rows | An empty table is written |
| Destination holds rows, `allow_empty_full_load` is `false` (default) | The load fails with `EmptyFullLoadException`. Nothing is written |
| Destination holds rows, `allow_empty_full_load` is `true`, not partitioned | The destination is overwritten with 0 rows and a warning is logged |
| Destination holds rows, `allow_empty_full_load` is `true`, partitioned | The load succeeds, the existing rows are kept and a warning is logged |

A destination counts as partitioned when the entity has a `partition` column or the existing table is partitioned (see [Partition Handling](#partition-handling)). An empty slice contains no partitions, so there is nothing to replace. A table that is created from an empty slice is partitioned as the entity asks. If the existing table is not partitioned the way the entity asks, the load fails with `PartitionMismatchException`, also for an empty slice.

The error names the entity, the slice and the destination, for example: `Entity 1 (reference_data): slice '2025-07-01-slice.parquet' contains no rows, while path '/mnt/datalake/silver/reference_data' still holds data. The full load is refused. Nothing was written.`

An empty or missing slice is also logged as a warning: `Slice '<name>' not found or empty`.

An empty slice never advances the [watermark](WATERMARKS.md), and neither does a run that fails on this check.

If an entity can legitimately deliver an empty source, enable the setting on the entity or its connection:

```json
{
  "id": 1,
  "name": "reference_data",
  "processtype": "full",
  "settings": {
    "allow_empty_full_load": true
  }
}
```

See [Entity Configuration](../configuration/ENTITY_CONFIGURATION.md#common-settings) for the setting.

## Merge Strategy

Incremental processing using Delta Lake MERGE operations. Handles inserts, updates, and soft deletes.

### Configuration

```json
{
  "id": 2,
  "name": "transactions",
  "processtype": "merge",
  "watermark": [
    {
      "column_name": "ModifiedDate",
      "operation": "and",
      "expression": "'${last_value}'"
    }
  ],
  ...
}
```

### Behavior

1. **First run**: Falls back to Full strategy (no existing table to merge into). An empty slice creates an empty table
2. **Subsequent runs**:
   - An empty slice changes nothing in the destination. `allow_empty_full_load` has no effect on Merge
   - Matches records by primary key, and also by partition when [`move_keys`](#the-move_keys-setting) is `false`
   - Applies [partition filters](#partition-filters) to limit merge scope
   - Executes merge with these rules:

| Condition | Action |
|-----------|--------|
| Source `deleted = true`, target not deleted | Update only the target's `deleted` flag and `lastSeen` |
| Source `deleted = true`, target already deleted | The row stays as it is |
| Source not deleted, source hash ≠ target hash | Update all columns |
| Source not deleted, target deleted | Update all columns, which restores the row |
| Source not deleted, source hash = target hash, target not deleted | The row stays as it is |
| No match in target, source not deleted | Insert new record |

In these rules an empty (null) `deleted` flag in the target counts as not deleted. [Delete inference](DELETE_INFERENCE.md) only marks rows where the flag is false, so it skips rows with an empty flag.

`{prefix}lastSeen` is the time a row was last written, not the time it was last delivered. A record that only says which row to delete needs no other content than the key: the other columns of the row are kept. This also holds for an entity with `partition` columns. They can be left empty, unless they are part of a key that the library builds from the `businesskey` columns. With [`move_keys`](#the-move_keys-setting) set to `false`, fill them: see [Delete records and partitions](#delete-records-and-partitions).

Unchanged rows do not appear in Change Data Feed. Without deletion vectors, Delta may still rewrite files that hold matched rows, unchanged ones included, so the gain in load time varies.

> **Note:** A deleted row is restored whenever a slice delivers it as not deleted. Loading an old slice again can bring back a row that was rightly deleted later.

### Moved Keys in Merge

This section describes Merge with [`move_keys`](#the-move_keys-setting) on, which is the default. When a key arrives in another partition than the one that stores its row, the row is updated and moves to the new partition. A delete record moves nothing: it marks the row where it is.

This applies when the partition of a key can change while the key stays the same: the source delivers the primary key, or at least one partition column is not a `businesskey`. Otherwise another partition value gives another primary key, which is a new record.

> **Warning:** With `move_keys` on, Merge does not keep a row per partition for the same key. For a table with a row per load date or snapshot date, or with administrations that use the same numbers for different records, set [`move_keys`](#the-move_keys-setting) to `false`, or make that column a `businesskey`, which is the cleaner choice for a new table. When the source delivers the primary key, the key itself has to differ per partition. The stop for keys with several rows does not protect a key with exactly one earlier row: that row moves.

- A moved row is updated also when a delivered `SourceHash` is the same.
- A key that has a row in a partition of the slice keeps its rows in other partitions as they are. A warning is logged when a load comes across such a row, which not every load does.
- When a key has no row in the partitions of the slice and more than one row outside them, the load stops with `RepeatedKeyException` and nothing is written. The message gives the number of keys, or says `At least one key of the slice`. Rows marked as deleted count too, and a delete record for such a key stops the load as well. Remove the outdated rows, or set `move_keys` to `false`.
- When a delivered primary key occurs more than once in the slice and its row is in another partition, the load fails and nothing is written.
- [Delete inference](DELETE_INFERENCE.md#partition-filter) still only checks the partitions of the slice.
- Two loads at the same time that move or add the same key in different partitions can leave two rows.

**Load time:** when the slice holds keys that its partitions do not have, such as new keys, the load also reads the key column of the other partitions. Moved rows cause files in their old partitions to be rewritten, so many moves out of many partitions make a load clearly slower.

### The `move_keys` setting

`move_keys` decides what Merge and Historic do with a key that arrives in another partition. It is a boolean, default `true`, set on the entity or the connection. The entity value wins. A value other than `true` or `false` makes every Merge and Historic load of the entity fail before anything is written. Full ignores the setting.

A partition divides the table, for example per year or per administration. It does not have to be part of the `businesskey`. The setting matters when the partition of a key can change while the key stays the same: the source delivers the primary key, or at least one partition column is not a `businesskey`. Otherwise both values give the same result.

| Value | What a row is | A key arrives in another partition | Use it when |
|-------|---------------|------------------------------------|-------------|
| `true` (default) | The key | Its row moves along. Merge updates the row, Historic closes the current version and adds a new one | A key is one record in the whole table |
| `false` | The key plus the values of all partition columns | It gets a row of its own there. The row in the other partition stays as it is | The same number in another administration is another record, administrations are loaded into one table at the same time, or the table keeps a row per load date |

> **Warning:** When two administrations use the same number for different records, and the administration is not a `businesskey`, the default takes rows away. A number that has no row yet in its own administration then takes the row of the other one: Merge overwrites it, Historic closes it. When there is one such row, the load succeeds without a warning. Set `move_keys` to `false` before you load the second administration, or make the administration a `businesskey`, which is the cleaner choice for a new table.

Example: customer numbers that are only unique within an administration.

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

An empty partition value (null, or an empty string) is a partition of its own, with both values of the setting.

With `true`, a load that looks for keys outside its partitions logs how long that took and how many keys move: `Checked for keys outside the partitions of the slice in <ms> ms, <n> key(s) move.` When you do not expect keys to move, a number above 0 is a reason to check the setting.

#### Rows per partition

With `false`:

- A load only changes the row of a key in the partition that the key arrives in. This also holds when the slice has several partitions.
- When a key really changes partition, its old row stays. Remove it with a [delete record](#delete-records-and-partitions) or with [delete inference](DELETE_INFERENCE.md), which only checks the partitions of the slice.
- A primary key that the library builds from the `businesskey` columns can occur only once in a slice, also across partitions. Otherwise the load fails with `DuplicateBusinesskeyException`. Load administrations with overlapping numbers in separate slices, and do the same for a table with a row per load date.
- A primary key that the source delivers can occur in several partitions of one slice. The load fails when two records of the slice apply to the same stored row.
- In the metrics, a key that is new to its partition counts as `inserted`.
- The load does not search the other partitions for keys. On a large table where keys never move, this saves load time.

Changing the setting to `false` does not bring back rows that already moved. To add them again, load a slice with all records of the partition that lost them.

#### Delete records and partitions

With `false`, give delete records the values of the partition columns. Then only the row in that partition is deleted. When a delete record leaves a partition column empty:

- That column matches every value, within the [partitions of the slice](#partition-filters). The partition columns that are filled have to be equal.
- Merge marks every row that it matches as deleted, in its own partition. Historic closes them and adds one deleted version, which keeps the empty partition value of the delete record. When the key comes back, that deleted version stays current next to the new row.
- When it matches several rows with Historic, that deleted version included, the log warns that a key had more than one current row. That is not an error here.
- When all records of the slice leave the column empty, for example a slice with only delete records, only the empty partition is searched. Existing rows in other partitions are not deleted, and the load logs a warning. Historic does add a deleted row in the empty partition.

#### Loading partitions at the same time

With `false`, loads of different partitions can write to the same table at the same time. There are two exceptions:

- Loads with `delete_missing` can conflict and fail with Delta's `ConcurrentAppendException`. Run them one after the other, or run the failed load again.
- The first Historic load on a table of a version before 1.8.0 [converts the source hash](#tables-written-by-earlier-versions) and reads the whole table for it. Do not run other loads on the table meanwhile.

### Partition filters

For an entity with `partition` columns, Merge and Historic look for matching rows in the partitions that the slice holds. For a key that can move, both also look in the other partitions, unless [`move_keys`](#the-move_keys-setting) is `false`: see [Merge](#moved-keys-in-merge) and [Historic](#keys-that-move-to-another-partition).

- An empty partition value (null, or an empty string, which is stored as null) is matched like any other value.
- Values from the slice are compared in the data type of the partition column in the Silver table. With Merge, for example, the text `07` matches the integer partition `7`. A value that cannot be converted to that type matches no stored row.
- With several partition columns, the values are collected per column. The partitions that are searched are every combination of those values, also combinations that are not in the slice. This matters for [delete inference](DELETE_INFERENCE.md#partition-filter).

No configuration is needed.

### When to Use

- Large tables with incremental changes
- Systems that provide change data capture (CDC)
- Tables where you need upsert semantics
- When you want soft-delete support

### Metrics

Metrics are reported for incremental runs. On first run, processing diverts to the Full strategy.

After processing, the strategy logs detailed metrics:

| Metric | Description |
|--------|-------------|
| **recordsInSlice** | Total records in the source slice |
| **inserted** | New records added (no matching primary key in target) |
| **updated** | Source records that are not deleted and changed an existing row, including restored and [moved](#moved-keys-in-merge) rows |
| **unchanged** | Source records that are not deleted and matched a row that needed no change |
| **deleted** | Source records that arrived with the deleted flag set to true. This is a source-side metric and does not include records removed via [delete inference](DELETE_INFERENCE.md) |

The metric identity holds: **`inserted + updated + unchanged + deleted = recordsInSlice`**

`deleted` counts every source record with the flag set, also when the row was deleted already or does not exist. The `touched` metric is always 0.

### Delete Inference

When `delete_missing` is enabled, records in the target that are missing from the source (within the watermark window) are automatically soft-deleted. See [Delete Inference](DELETE_INFERENCE.md) for details.

## Historic Strategy (SCD Type 2)

Implements Slowly Changing Dimensions Type 2, maintaining a complete version history.

### Configuration

```json
{
  "id": 3,
  "name": "customer",
  "processtype": "historic",
  ...
}
```

### System Columns

The Historic strategy adds temporal tracking columns:

| Column | Type | Description |
|--------|------|-------------|
| `{prefix}ValidFrom` | Timestamp | When this version became active |
| `{prefix}ValidTo` | Timestamp | When this version was closed (`2999-12-31` for a current version) |
| `{prefix}IsCurrent` | Boolean | Whether this is the current version |
| `{prefix}SourceHash` | String | Hash for change detection |

### Behavior

1. **First run**: Falls back to Full strategy. An empty slice creates an empty table
2. **Subsequent runs**:
   - An empty slice changes nothing in the destination. `allow_empty_full_load` has no effect on Historic
   - Matches on primary key WHERE `IsCurrent = true`, and also on partition when [`move_keys`](#the-move_keys-setting) is `false`
   - Applies [partition filters](#partition-filters) to limit merge scope
   - When source hash differs from target:
     - Close current version: Set `ValidTo` and `IsCurrent = false`
     - Insert new version with updated values
   - New records (no PK match) are inserted directly
   - With `delete_missing`, current rows that are missing from the slice are closed and marked as deleted (see [Delete Inference](DELETE_INFERENCE.md))

### One Commit per Load

On an existing table, closing old versions, adding new versions and marking deletes happen in one commit. All of it is written, or nothing. The one-time [conversion of the source hash](#tables-written-by-earlier-versions) is a separate commit.

A load with nothing to change writes no commit, for example the same slice again with the same `processing.time`.

### Delivered Primary Keys

A source can deliver its own primary key column (`PK_<destination>`).

- A delivered key is compared in the data type of the key column in the Silver table. When a source changes its key from text to number, the stored text `07` and the delivered number `7` are different keys.
- When a delivered key occurs more than once in the slice and the table already has a current row for it, the load fails with `DuplicateBusinesskeyException` and nothing is written.
- The exception is an entity with [`move_keys`](#the-move_keys-setting) set to `false`: there a delivered key can occur in several partitions of the slice. The load only fails when two records apply to the same stored row.
- When such a key is new to the table, every row of it is added. With `move_keys` set to `false` this holds per partition. Two rows for the same new key in one partition then become two rows in the table, so deliver a key once per partition.

### Keys That Move to Another Partition

When a key arrives in another partition, its old current version is closed and one new version is added. If the key has no current row in the partitions of the slice and several outside them, all of those are closed.

This applies when the partition of a key can change while the key stays the same: the source delivers the primary key, or at least one partition column is not a `businesskey`. Otherwise another partition value gives another primary key, which is a new record.

With [`move_keys`](#the-move_keys-setting) set to `false`, the version in the other partition stays current and the key gets a current version of its own in the new partition. Use this when the same number in another administration is another record.

### More Than One Current Row

A key can already have more than one current row. When it arrives in a slice again, its current rows in the [partitions of the slice](#partition-filters) are closed, one new version is added and a warning is logged. This also happens when the content did not change. The closed rows stay in the history.

Current rows in a partition that the slice does not hold stay current, as long as the key also has a current row in a partition of the slice. They are repaired by a slice that holds all those partitions and delivers the key.

With [`move_keys`](#the-move_keys-setting) set to `false`, a current row per partition is normal. Only a key with several current rows in the same partition is repaired. Add the partition columns to the `SELECT` and the `GROUP BY` of the query below.

A key that does not arrive again keeps its copies. To find keys with more than one current row, replace `<table>` with your table, `<key column>` with `PK_<destination>` and `<prefix>` with your system field prefix:

```sql
SELECT <key column>, COUNT(*) AS current_rows
FROM <table>
WHERE <prefix>IsCurrent = true
GROUP BY <key column>
HAVING COUNT(*) > 1;
```

### Loads at the Same Time

A load stops with `ConcurrentLoadException` when another load changed the same keys in the meantime, for example:

- it already applied the same change
- it added the same new key with other content, in a partition that this load searches
- it closed or moved a row that this load was about to close

Nothing is written by the load that stops, and it can be run again. Delta's own concurrency errors are passed on unchanged, so let a retry handle both.

Known limits:

- Not every overlap stops a load. When another load has already written a different change to a key that this load also changes, that version can be closed and replaced by the version of this load.
- With [`move_keys`](#the-move_keys-setting) on, two loads at the same time that each add the same new key in different partitions can leave two current rows. The query under [More Than One Current Row](#more-than-one-current-row) finds them.
- With `delete_missing`, see the [limits on concurrent loads](DELETE_INFERENCE.md#loads-at-the-same-time).

To load several partitions of one table at the same time, see [Loading partitions at the same time](#loading-partitions-at-the-same-time).

### Columns and Data Types

With Delta schema evolution (`spark.databricks.delta.schema.autoMerge.enabled`) off:

- A new column or nested field in the slice is left out.
- A column or nested field of the Silver table that is missing from the slice makes the load fail before anything is written.

A data type that differs from the Silver column is converted to the type of the column where Delta allows it.

With schema evolution on, new columns are only added by a load that has something to write. On Databricks Runtime 17.3 this includes a new field inside an existing structure. With open source Delta 4.0, a load that has such a field and something to write fails and writes nothing.

### Version Lifecycle

```
Initial load:
  Customer 123: {data_v1, ValidFrom=2024-01-01, ValidTo=2999-12-31, IsCurrent=true}

Update received:
  Customer 123: {data_v2, ...}

After processing:
  Customer 123: {data_v1, ValidFrom=2024-01-01, ValidTo=2024-06-15, IsCurrent=false}
  Customer 123: {data_v2, ValidFrom=2024-06-15, ValidTo=2999-12-31, IsCurrent=true}
```

### When to Use

- Dimension tables requiring audit trail
- Regulatory/compliance requirements for history
- Analytics needing point-in-time snapshots
- Master data where changes must be tracked

### Metrics

Metrics are reported for incremental runs. On first run, processing diverts to the Full strategy.

After processing, the strategy logs detailed metrics:

| Metric | Description |
|--------|-------------|
| **recordsInSlice** | Total records in the source slice |
| **inserted** | Records with no current version with the same primary key in the target. A record that returns after delete inference closed it counts here too |
| **updated** | Records that got a new version of an existing key: the content changed, the key [moved to another partition](#keys-that-move-to-another-partition), or the key had [more than one current row](#more-than-one-current-row) |
| **unchanged** | Records that matched a current target record and needed no new version |
| **deleted** | Records automatically soft-deleted because they were missing from the source (via [delete inference](DELETE_INFERENCE.md)). This is a target-side metric and is not included in the source-side identity. |

Source-side identity: **`inserted + updated + unchanged = recordsInSlice`**

> **Note:** The `deleted` metric has different semantics between Merge and Historic strategies. In Merge, `deleted` counts source records arriving with the deleted flag (source-side). In Historic, `deleted` counts target records removed via delete inference (target-side). These values are not directly comparable.

### Querying Historic Data

```sql
-- Current state
SELECT * FROM silver.customer WHERE dlf_IsCurrent = true

-- Point-in-time snapshot
SELECT * FROM silver.customer
WHERE dlf_ValidFrom <= '2024-03-15'
  AND dlf_ValidTo > '2024-03-15'

-- Full history for a customer
SELECT * FROM silver.customer
WHERE customer_id = 123
ORDER BY dlf_ValidFrom
```

## Processing Time Override

All strategies accept an optional processing time parameter. This controls the timestamp used for temporal columns.

### Usage

```scala
val options = Map("processing.time" -> "2025-05-05T12:00:00")
val processing = new Processing(entity, "slice.parquet", options)
processing.Process()
```

### Behavior

- If not specified, uses current system time
- Must be ISO-8601 format
- Invalid timestamps log a warning and fall back to current time

### Caution

The library does not validate temporal succession. Providing an earlier `processing.time` than previously processed data can result in inconsistent `ValidFrom/ValidTo` ranges in Historic mode.

Loading the same slice again with the same `processing.time` writes nothing in Historic mode. A different slice with a `processing.time` that was used before can give a version whose `ValidFrom` equals its `ValidTo`.

## Choosing a Strategy

```
                    ┌─────────────────────────────┐
                    │   Do you need version       │
                    │   history (SCD Type 2)?     │
                    └─────────────┬───────────────┘
                                  │
                    ┌─────────────┴───────────────┐
                    ▼                             ▼
                   Yes                           No
                    │                             │
                    ▼                             ▼
               Historic              ┌────────────────────────┐
                                     │  Is data incrementally │
                                     │  changing?             │
                                     └───────────┬────────────┘
                                                 │
                                ┌────────────────┴────────────┐
                                ▼                             ▼
                               Yes                           No
                                │                             │
                                ▼                             ▼
                             Merge                          Full
```

## Error Handling

### Duplicate Business Keys

If the source slice contains duplicate business keys, processing fails with `DuplicateBusinesskeyException`. This prevents data quality issues in the silver layer. It also applies when the duplicates are in different partitions, whatever the value of [`move_keys`](#the-move_keys-setting). For a primary key that the source delivers itself, Historic applies the rules under [Delivered Primary Keys](#delivered-primary-keys).

### Repeated Key

A Merge load fails with `RepeatedKeyException` when a key that would [move](#moved-keys-in-merge) has more than one row outside the partitions of the slice. Nothing is written. Remove the outdated rows, or set `move_keys` to `false` on the entity or connection.

### Concurrent Load

A Historic load that meets changes of another load fails with `ConcurrentLoadException`. It writes nothing and can be run again. See [Loads at the Same Time](#loads-at-the-same-time).

### Empty Full Load

If a `full` load receives an empty slice while the destination still holds rows, processing fails with `EmptyFullLoadException` and nothing is written. This prevents an empty or missing source file from wiping the silver table. Set `allow_empty_full_load` to `true` on the entity or connection if an empty slice is expected: an unpartitioned destination is then emptied, a partitioned one keeps its rows. See [Empty slices](#empty-slices).

### Destination Is Not a Delta Table

If the destination is a catalog table that already exists but is not a Delta table, or is a view, every processing type (`full`, `merge` and `historic`) fails with `NotADeltaTableException` and nothing is written. The message reads: `Destination table '<name>' exists but is not a Delta table. Nothing was written. Drop or migrate the table, or point the entity at a different destination. Catalog error: <details>` The details come from the catalog. If they point to missing privileges rather than a non-Delta table, fix the grants first. A table that does not exist yet is a normal first run. Path destinations are not affected.

### Partition Mismatch

If a full load finds that the existing destination is not partitioned the way the entity's `partition` columns ask, it fails with `PartitionMismatchException` and nothing is written. See [Partitioning and liquid clustering](#partitioning-and-liquid-clustering).

### Schema Drift

All strategies detect schema differences between source and target:
- Column additions are logged as warnings
- Column removals are logged as warnings
- Type mismatches are logged as warnings

Processing continues with the current source schema.

For Merge and Historic, new source columns are added to the table only when Delta schema evolution (`spark.databricks.delta.schema.autoMerge.enabled`) is on. When it is off, Merge and Historic leave a new column out. A column that the table has and the slice lacks then makes a Merge or Historic load fail. See [Columns and Data Types](#columns-and-data-types) for Historic.

## See Also

- [Entity Configuration](../configuration/ENTITY_CONFIGURATION.md)
- [Watermarks](WATERMARKS.md)
- [Delete Inference](DELETE_INFERENCE.md)
