# Entity Configuration

This document describes how to configure entities in Datalake Foundation, including column definitions, field roles, and settings hierarchy.

## Entity Structure

An entity represents a data table or dataset that flows through the bronze-to-silver pipeline. Each entity is defined in the metadata JSON with the following properties:

```json
{
  "id": 1,
  "name": "customer",
  "group": "sales",
  "destination": "dim_customer",
  "enabled": true,
  "secure": false,
  "connection": "AdventureWorksSql",
  "connectiongroup": "erp_group",
  "processtype": "merge",
  "watermark": [],
  "columns": [],
  "settings": {},
  "transformations": []
}
```

### Entity Properties

| Property | Type | Required | Description |
|----------|------|----------|-------------|
| `id` | Integer | Yes | Unique identifier for the entity |
| `name` | String | Yes | Source entity name (used in bronze path) |
| `group` | String | No | Logical grouping for batch processing |
| `destination` | String | No | Target name in silver layer (defaults to `name`) |
| `enabled` | Boolean | No | Whether processing is enabled (default: `true`) |
| `secure` | Boolean | No | Use secure container suffix paths (default: `false`) |
| `connection` | String | Yes | Reference to a connection definition |
| `connectiongroup` | String | No | Connection-level grouping |
| `processtype` | String | Yes | Processing strategy: `full`, `merge`, or `historic` |
| `watermark` | Array | No | Watermark column definitions for incremental processing |
| `columns` | Array | No | Column definitions with types and roles |
| `settings` | Object | No | Entity-specific settings (override connection/environment) |
| `transformations` | Array | No | Custom transformation expressions |

## Column Definitions

Columns define the schema and behavior of entity fields. Each column can have multiple field roles that determine how it's used during processing.

```json
{
  "columns": [
    {
      "name": "customer_id",
      "newname": "CustomerID",
      "datatype": "integer",
      "fieldroles": ["businesskey"],
      "expression": ""
    },
    {
      "name": "",
      "newname": "Region",
      "datatype": "string",
      "fieldroles": ["calculated", "partition"],
      "expression": "'EMEA'"
    }
  ]
}
```

### Column Properties

| Property | Type | Description |
|----------|------|-------------|
| `name` | String | Source column name (empty for calculated columns) |
| `newname` | String | Target column name (rename during processing) |
| `datatype` | String | Target data type for casting |
| `fieldroles` | Array | List of roles this column fulfills |
| `expression` | String | Spark SQL expression for calculated columns |

### Supported Data Types

- `string` - StringType
- `integer` - IntegerType
- `long` - LongType
- `float` - FloatType
- `double` - DoubleType
- `boolean` - BooleanType
- `date` - DateType
- `timestamp` - TimestampType
- `decimal(precision,scale)` - DecimalType (e.g., `decimal(18,2)`)

## Field Roles

Field roles define how columns are used during processing. A column can have multiple roles.

### `businesskey`

Columns marked as `businesskey` form the natural key of the entity. They are used to:
- Generate the primary key hash (`PK_<destination>`)
- Match records during merge operations
- Detect duplicates (throws `DuplicateBusinesskeyException`)

```json
{
  "name": "customer_id",
  "fieldroles": ["businesskey"]
}
```

Multiple columns can be business keys - they are combined to form a composite key:

```json
{
  "columns": [
    {"name": "region", "fieldroles": ["businesskey"]},
    {"name": "customer_id", "fieldroles": ["businesskey"]}
  ]
}
```

### `partition`

Columns marked as `partition` are used as Delta Lake partition columns. This affects:
- How data is physically organized on storage
- Partition pruning during merge operations, rows with an empty partition value included (see [Partition filters](../processing/PROCESSING_STRATEGIES.md#partition-filters))
- Whether a key can move: with Merge and Historic, the row of a key that arrives in another partition moves along. Set `move_keys` to `false` when the same key in another partition is another record. See [The `move_keys` setting](../processing/PROCESSING_STRATEGIES.md#the-move_keys-setting)
- What a full load replaces: only the partitions present in the slice (see [Partition Handling](../processing/PROCESSING_STRATEGIES.md#partition-handling))

```json
{
  "name": "year",
  "fieldroles": ["partition"]
}
```

A load cannot change the partitioning of an existing table. Removing the role leaves the table partitioned. Adding it to a table that exists unpartitioned or clustered makes a full load fail with `PartitionMismatchException`; remove the role or recreate the table as partitioned.

### `calculated`

Calculated columns are derived from expressions rather than source data. When a column has `calculated` role:
- The `name` field can be empty
- The `expression` field contains a [Spark SQL expression](EXPRESSIONS.md#calculated-columns)
- The column is added to the DataFrame during transformation

```json
{
  "name": "",
  "newname": "ProcessedDate",
  "datatype": "date",
  "fieldroles": ["calculated"],
  "expression": "current_date()"
}
```

### Combining Roles

A column can have multiple roles. For example, a calculated column that is also part of the business key:

```json
{
  "name": "",
  "newname": "Administration",
  "datatype": "integer",
  "fieldroles": ["calculated", "businesskey", "partition"],
  "expression": "950"
}
```

## Settings Hierarchy

Settings can be defined at three levels, with more specific levels overriding general ones:

```
Environment Settings (most general)
    └── Connection Settings
        └── Entity Settings (most specific)
```

### Environment Settings

Defined in the `environment` block:

```json
{
  "environment": {
    "name": "production",
    "root_folder": "/mnt/datalake",
    "timezone": "Europe/Amsterdam",
    "raw_path": "/${connection}/${entity}",
    "bronze_path": "/${connection}/${entity}",
    "silver_path": "/${connection}/${destination}",
    "systemfield_prefix": "dlf_",
    "output_method": "paths"
  }
}
```

### Connection Settings

Defined in each connection's `settings` block:

```json
{
  "connections": [
    {
      "name": "AdventureWorksSql",
      "enabled": true,
      "settings": {
        "server": "sql-server.example.com",
        "database": "AdventureWorks2022"
      }
    }
  ]
}
```

### Entity Settings

Defined in each entity's `settings` block (overrides connection settings):

```json
{
  "entities": [
    {
      "id": 1,
      "name": "customer",
      "settings": {
        "silver_table": "silver_sales.dim_customer",
        "delete_missing": true
      }
    }
  ]
}
```

### Common Settings

| Setting | Level | Description |
|---------|-------|-------------|
| `raw_path` | Environment/Entity | Path pattern for raw files |
| `bronze_path` | Environment/Entity | Path pattern for bronze layer |
| `silver_path` | Environment/Entity | Path pattern for silver layer |
| `bronze_table` | Entity | Unity Catalog table name for bronze |
| `silver_table` | Entity | Unity Catalog table name for silver |
| `output_method` | Environment/Entity | Output type: `paths` or `catalog` |
| `delete_missing` | Entity | Enable delete inference (see [Delete Inference](../processing/DELETE_INFERENCE.md)) |
| `move_keys` | Connection/Entity | Merge and Historic: move the row of a key that arrives in another partition. With `false`, a key has a row per partition. Boolean, default `true`. The entity value overrides the connection value. See [The `move_keys` setting](../processing/PROCESSING_STRATEGIES.md#the-move_keys-setting) |
| `allow_empty_full_load` | Connection/Entity | Accept an empty slice on a `full` load when the destination still holds rows. An unpartitioned destination is emptied, a partitioned one keeps its rows. Boolean, default `false`. The entity value overrides the connection value. See [Empty slices](../processing/PROCESSING_STRATEGIES.md#empty-slices) |

Example: a source that is legitimately empty at times (for instance a table that is cleared after each export) can opt in on the entity:

```json
{
  "id": 3,
  "name": "pending_orders",
  "processtype": "full",
  "settings": {
    "allow_empty_full_load": true
  }
}
```

Set it on a connection to apply to all entities of that connection, and set it to `false` on an entity to switch it back off. A value that is not a valid boolean is treated as `false`.

Example: an entity whose numbers are only unique within an administration, with a partition per administration, turns off moving keys. The same setting fits a table that keeps a row per load date:

```json
{
  "id": 4,
  "name": "customer",
  "processtype": "merge",
  "columns": [
    {"name": "customer_id", "fieldroles": ["businesskey"]},
    {"name": "administration", "fieldroles": ["partition"]}
  ],
  "settings": {
    "move_keys": false
  }
}
```

On a connection, `move_keys` applies to all Merge and Historic entities of that connection. A value that is not `true` or `false` makes their loads fail.

### Expression Variables

Path and table settings support [expression variables](EXPRESSIONS.md#path-and-table-settings):

| Variable | Description |
|----------|-------------|
| `${connection}` | Connection name |
| `${entity}` | Entity source name |
| `${destination}` | Entity destination name |
| `${today}` | Current date (yyyyMMdd format) |
| `${settings_<key>}` | Value of any setting by key |

Example:
```json
{
  "silver_table": "silver_${connection}.${destination}",
  "bronze_path": "/${connection}/${entity}/${today}"
}
```

## Entity Transformations

Transformations allow injecting custom [Spark SQL expressions](EXPRESSIONS.md#entity-transformations) during processing. Each transformation is an array of SELECT expressions applied to the DataFrame:

```json
{
  "transformations": [
    ["customer_id", "concat(first_name, ' ', last_name) as FullName", "upper(region) as Region"],
    ["*", "year(order_date) as OrderYear"]
  ]
}
```

Each array represents one transformation step. Only columns listed in the expression array are kept in the output — use `"*"` to include all existing columns alongside new expressions. Multiple steps are applied in sequence.

Transformations are applied early in the processing pipeline, before system columns are added.

## Example: Complete Entity Configuration

```json
{
  "id": 42,
  "name": "sales_order",
  "group": "sales",
  "destination": "fact_sales",
  "enabled": true,
  "connection": "AdventureWorksSql",
  "processtype": "merge",
  "watermark": [
    {
      "column_name": "ModifiedDate",
      "operation": "and",
      "expression": "'${last_value}'"
    }
  ],
  "columns": [
    {
      "name": "SalesOrderID",
      "fieldroles": ["businesskey"]
    },
    {
      "name": "OrderDate",
      "datatype": "date",
      "fieldroles": ["partition"]
    },
    {
      "name": "TotalDue",
      "datatype": "decimal(18,2)",
      "fieldroles": []
    },
    {
      "name": "",
      "newname": "LoadDate",
      "datatype": "timestamp",
      "fieldroles": ["calculated"],
      "expression": "current_timestamp()"
    }
  ],
  "settings": {
    "silver_table": "silver_sales.fact_sales",
    "delete_missing": true
  },
  "transformations": []
}
```

## See Also

- [Expression Languages](EXPRESSIONS.md)
- [Processing Strategies](../processing/PROCESSING_STRATEGIES.md)
- [Watermarks](../processing/WATERMARKS.md)
- [IO Output Modes](../outputs/IO_OUTPUT_MODES.md)
