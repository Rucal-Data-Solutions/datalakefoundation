package datalake.processing

import org.scalatest.funsuite.AnyFunSuite
import datalake.metadata._
import org.apache.spark.sql.functions._
import org.apache.spark.scheduler.{ SparkListener, SparkListenerJobStart }
import org.apache.spark.sql.catalyst.plans.logical.{ CreateTableAsSelect, ReplaceTableAsSelect }
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.execution.datasources.SaveIntoDataSourceCommand
import org.apache.spark.sql.util.{ CaseInsensitiveStringMap, QueryExecutionListener }
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException
import org.apache.spark.sql.connector.catalog.{ Column, Identifier, Table, TableCapability }
import org.apache.spark.sql.connector.catalog.{ TableCatalog, TableChange }
import org.apache.spark.sql.connector.expressions.{ Expressions, Transform }
import org.apache.spark.sql.types.{ IntegerType, StringType, StructType }

object PartitionedStubCatalog {
  val Database = "stub_shared_db"
  val Table = "stub_shared_table"
}

// A second catalog holding one table, partitioned on region. Only metadata can be read.
class PartitionedStubCatalog extends TableCatalog {
  private var catalogName: String = _

  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit =
    catalogName = name
  override def name(): String = catalogName

  override def loadTable(ident: Identifier): Table = {
    val known = ident.namespace().sameElements(Array(PartitionedStubCatalog.Database)) &&
      ident.name() == PartitionedStubCatalog.Table
    if (!known) throw new NoSuchTableException(ident)
    new Table {
      override def name(): String = ident.toString
      override def schema(): StructType =
        new StructType().add("ID", IntegerType).add("region", StringType)
      override def columns(): Array[Column] =
        Array(Column.create("ID", IntegerType), Column.create("region", StringType))
      override def partitioning(): Array[Transform] = Array(Expressions.identity("region"))
      override def capabilities(): java.util.Set[TableCapability] =
        java.util.Collections.emptySet[TableCapability]()
    }
  }

  private def readOnly = throw new UnsupportedOperationException("read only stub")
  override def listTables(namespace: Array[String]): Array[Identifier] = readOnly
  override def createTable(
      ident: Identifier,
      columns: Array[Column],
      partitions: Array[Transform],
      properties: java.util.Map[String, String]
  ): Table = readOnly
  override def alterTable(ident: Identifier, changes: TableChange*): Table = readOnly
  override def dropTable(ident: Identifier): Boolean = readOnly
  override def renameTable(from: Identifier, to: Identifier): Unit = readOnly
}

class FullProcessingSpec extends AnyFunSuite with SparkSessionTest {

  private def createTestEntity(
      entityId: Int,
      testId: String,
      hasPartition: Boolean = false,
      useCatalog: Boolean = false,
      entitySettings: Seq[String] = Seq.empty,
      connectionSettings: Seq[String] = Seq.empty,
      bronzeTable: Option[String] = None,
      partitionOnSource: Boolean = false,
      processType: String = "full",
      environment: Option[Environment] = None,
      extraColumns: Seq[String] = Seq.empty
  ): (Entity, Output, Paths) = {
    val partitionColumn = if (hasPartition) """
      {
        "name": "",
        "newname": "region",
        "datatype": "string",
        "fieldroles": ["calculated", "partition"],
        "expression": "'EMEA'"
      },""" else if (partitionOnSource) """
      {
        "name": "region",
        "fieldroles": ["partition"]
      },""" else ""

    val silverSetting = if (useCatalog) s""" "silver_table": "test_db_${testId}.test_table" """ else ""
    val bronzeSetting = bronzeTable.map(t => s""" "bronze_table": "$t" """).toSeq
    val allEntitySettings =
      (Seq(silverSetting).filter(_.trim.nonEmpty) ++ bronzeSetting ++ entitySettings).mkString(",\n")

    val testMetadataJson = s"""
    {
      "environment": {
        "name": "DEBUG (FULL TEST)",
        "timezone": "Europe/Amsterdam",
        "root_folder": "${testBasePath.replace("\\", "/")}",
        "raw_path": "/$${connection}/$${entity}",
        "bronze_path": "/$${connection}/$${entity}",
        "silver_path": "/$${connection}/$${destination}",
        "secure_container_suffix": "-secure",
        "systemfield_prefix": "${randomPrefix}",
        "output_method": "paths"
      },
      "connections": [
        {
          "name": "test_connection",
          "enabled": true,
          "settings": {${connectionSettings.mkString(",")}}
        }
      ],
      "entities": [
        {
          "id": ${entityId},
          "name": "full_test_${Math.abs(testId.hashCode) % 1000000}",
          "enabled": true,
          "connection": "test_connection",
          "processtype": "${processType}",
          "watermark": [],
          "columns": [
            ${partitionColumn}
            ${extraColumns.map(_ + ",").mkString}
            {
              "name": "ID",
              "fieldroles": ["businesskey"]
            }
          ],
          "settings": {
            ${allEntitySettings}
          },
          "transformations": []
        }
      ]
    }
    """

    val settings = new StringMetadataSettings()
    settings.initialize(testMetadataJson)
    val metadata = new Metadata(settings, environment.getOrElse(override_env))
    val entity = metadata.getEntity(entityId)
    val output = entity.getOutput
    val paths = entity.getPaths

    (entity, output, paths)
  }

  test("Full processing writes all records to Delta table at path") {
    import spark.implicits._

    val testId = s"full_basic_${System.currentTimeMillis()}_${scala.util.Random.nextInt(10000)}"
    val (testEntity, output, paths) = createTestEntity(2000, testId)

    val testData = Seq(
      (1, "Alice", testId),
      (2, "Bob", testId),
      (3, "Charlie", testId)
    ).toDF("ID", "name", "test_id")

    val slice = s"full_basic_${testId}.parquet"
    testData.write.mode("overwrite").parquet(s"${paths.bronzepath}/$slice")

    val proc = new Processing(testEntity, slice)
    proc.Process(Full)

    val result = output.silver match {
      case pathLoc: PathLocation => spark.read.format("delta").load(pathLoc.path).filter($"test_id" === testId)
      case tableLoc: TableLocation => spark.read.table(tableLoc.table).filter($"test_id" === testId)
      case _ => throw new IllegalStateException("Unexpected output method type")
    }

    assert(result.count() === 3, "Full load should write all 3 records")

    val columns = result.columns
    assert(columns.contains(s"${randomPrefix}SourceHash"), "Should have SourceHash field")
    assert(columns.contains(s"${randomPrefix}deleted"), "Should have deleted field")
    assert(columns.contains(s"${randomPrefix}lastSeen"), "Should have lastSeen field")
  }

  test("Full processing with partitioned data uses dynamic partition overwrite") {
    import spark.implicits._

    val testId = s"full_partition_${System.currentTimeMillis()}_${scala.util.Random.nextInt(10000)}"
    val (testEntity, output, paths) = createTestEntity(2001, testId, hasPartition = true)

    // Step 1: Initial full load
    val initialData = Seq(
      (1, "Alice", testId),
      (2, "Bob", testId)
    ).toDF("ID", "name", "test_id")

    val initialSlice = s"initial_partition_${testId}.parquet"
    initialData.write.mode("overwrite").parquet(s"${paths.bronzepath}/$initialSlice")

    val initialProc = new Processing(testEntity, initialSlice)
    initialProc.Process(Full)

    // Step 2: Overwrite with new data for the same partition
    val newData = Seq(
      (3, "Charlie", testId),
      (4, "Dave", testId)
    ).toDF("ID", "name", "test_id")

    val newSlice = s"overwrite_partition_${testId}.parquet"
    newData.write.mode("overwrite").parquet(s"${paths.bronzepath}/$newSlice")

    val newProc = new Processing(testEntity, newSlice)
    newProc.Process(Full)

    val result = output.silver match {
      case pathLoc: PathLocation => spark.read.format("delta").load(pathLoc.path).filter($"test_id" === testId)
      case tableLoc: TableLocation => spark.read.table(tableLoc.table).filter($"test_id" === testId)
      case _ => throw new IllegalStateException("Unexpected output method type")
    }

    // With dynamic partition overwrite, only the EMEA partition is overwritten
    // Old records in the same partition should be replaced
    assert(result.count() === 2, "Dynamic partition overwrite should replace old data in the same partition")
    assert(result.filter($"ID" === 3).count() === 1, "New record Charlie should exist")
    assert(result.filter($"ID" === 4).count() === 1, "New record Dave should exist")
  }

  test("Full processing with table location creates database if needed") {
    import spark.implicits._

    val testId = s"full_catalog_${System.currentTimeMillis()}_${scala.util.Random.nextInt(10000)}"
    val (testEntity, output, paths) = createTestEntity(2002, testId, useCatalog = true)

    // Clean up any existing database
    try {
      spark.sql(s"DROP DATABASE IF EXISTS `test_db_${testId}` CASCADE")
    } catch {
      case _: Exception =>
    }

    val testData = Seq(
      (1, "Alice", testId),
      (2, "Bob", testId)
    ).toDF("ID", "name", "test_id")

    val slice = s"catalog_${testId}.parquet"
    val bronzePath = output.bronze.asInstanceOf[PathLocation].path
    testData.write.mode("overwrite").parquet(s"$bronzePath/$slice")

    val proc = new Processing(testEntity, slice)
    proc.Process(Full)

    // Verify database was created
    val databases = spark.sql("SHOW DATABASES").collect().map(_.getString(0))
    assert(databases.contains(s"test_db_${testId}"), s"Database 'test_db_${testId}' should have been created")

    // Verify table contains data
    val result = spark.read.table(s"test_db_${testId}.test_table")
    assert(result.count() === 2, "Table should contain 2 records")

    // Cleanup
    try {
      spark.sql(s"DROP DATABASE IF EXISTS `test_db_${testId}` CASCADE")
    } catch {
      case _: Exception =>
    }
  }

  test("Full processing with various data types") {
    import spark.implicits._

    val testId = s"full_types_${System.currentTimeMillis()}_${scala.util.Random.nextInt(10000)}"
    val (testEntity, output, paths) = createTestEntity(2003, testId)

    val testData = Seq(
      (1, "text_value", 42L, 3.14, true, testId),
      (2, null, 0L, 0.0, false, testId)
    ).toDF("ID", "string_col", "long_col", "double_col", "bool_col", "test_id")

    val slice = s"types_${testId}.parquet"
    testData.write.mode("overwrite").parquet(s"${paths.bronzepath}/$slice")

    val proc = new Processing(testEntity, slice)
    proc.Process(Full)

    val result = output.silver match {
      case pathLoc: PathLocation => spark.read.format("delta").load(pathLoc.path).filter($"test_id" === testId)
      case tableLoc: TableLocation => spark.read.table(tableLoc.table).filter($"test_id" === testId)
      case _ => throw new IllegalStateException("Unexpected output method type")
    }

    assert(result.count() === 2, "Should handle various data types")

    val row1 = result.filter($"ID" === 1).first()
    assert(row1.getAs[String]("string_col") === "text_value")
    assert(row1.getAs[Long]("long_col") === 42L)
    assert(row1.getAs[Double]("double_col") === 3.14)
    assert(row1.getAs[Boolean]("bool_col") === true)

    // Null string should be handled
    val row2 = result.filter($"ID" === 2).first()
    assert(row2.isNullAt(row2.fieldIndex("string_col")), "Null values should be preserved")
  }

  // ---- Empty slice protection (#72) ----

  private def readSilver(output: Output) = output.silver match {
    case PathLocation(path)  => spark.read.format("delta").load(path)
    case TableLocation(name) => spark.read.table(name)
  }

  private def writeSlice(paths: Paths, slice: String, ids: Seq[Int], testId: String): Unit = {
    import spark.implicits._
    ids.map(i => (i, s"name_$i", testId)).toDF("ID", "name", "test_id")
      .write.mode("overwrite").parquet(s"${paths.bronzepath}/$slice")
  }

  private def writeEmptySlice(paths: Paths, slice: String): Unit = {
    import spark.implicits._
    Seq.empty[(Int, String, String)].toDF("ID", "name", "test_id")
      .write.mode("overwrite").parquet(s"${paths.bronzepath}/$slice")
  }

  private def uniqueId(prefix: String) =
    s"${prefix}_${System.currentTimeMillis()}_${scala.util.Random.nextInt(10000)}"

  test("Empty slice on first run creates an empty table") {
    val testId = uniqueId("empty_first")
    val (entity, output, paths) = createTestEntity(2100, testId)
    writeEmptySlice(paths, "empty.parquet")

    new Processing(entity, "empty.parquet").Process(Full)

    assert(silverExists(output))
    assert(readSilver(output).count() === 0)
  }

  private def silverExists(output: Output): Boolean = output.silver match {
    case PathLocation(path)  => io.delta.tables.DeltaTable.isDeltaTable(spark, path)
    case TableLocation(name) => spark.catalog.tableExists(name)
  }

  test("Empty slice on a destination with rows throws when allow_empty_full_load is absent") {
    val testId = uniqueId("empty_guard")
    val (entity, output, paths) = createTestEntity(2101, testId)
    writeSlice(paths, "data.parquet", Seq(1, 2, 3), testId)
    writeEmptySlice(paths, "empty.parquet")
    new Processing(entity, "data.parquet").Process(Full)

    val ex = intercept[EmptyFullLoadException] {
      new Processing(entity, "empty.parquet").Process(Full)
    }
    assert(ex.getMessage.contains("Entity 2101"))
    assert(ex.getMessage.contains("allow_empty_full_load"))
    assert(readSilver(output).count() === 3, "Destination must be untouched")
  }

  test("Empty slice overwrites the destination when the entity allows it") {
    val testId = uniqueId("empty_entity_true")
    val (entity, output, paths) = createTestEntity(
      2102, testId, entitySettings = Seq(""""allow_empty_full_load": true"""))
    writeSlice(paths, "data.parquet", Seq(1, 2, 3), testId)
    writeEmptySlice(paths, "empty.parquet")
    new Processing(entity, "data.parquet").Process(Full)

    new Processing(entity, "empty.parquet").Process(Full)

    assert(readSilver(output).count() === 0)
  }

  test("Connection setting allows empty full load and the entity setting wins") {
    val connTrue = Seq(""""allow_empty_full_load": true""")

    val idA = uniqueId("empty_conn_true")
    val (entityA, outputA, pathsA) = createTestEntity(2103, idA, connectionSettings = connTrue)
    writeSlice(pathsA, "data.parquet", Seq(1, 2), idA)
    writeEmptySlice(pathsA, "empty.parquet")
    new Processing(entityA, "data.parquet").Process(Full)
    new Processing(entityA, "empty.parquet").Process(Full)
    assert(readSilver(outputA).count() === 0)

    val idB = uniqueId("empty_entity_false")
    val (entityB, outputB, pathsB) = createTestEntity(
      2104, idB,
      entitySettings = Seq(""""allow_empty_full_load": false"""),
      connectionSettings = connTrue)
    writeSlice(pathsB, "data.parquet", Seq(1, 2), idB)
    writeEmptySlice(pathsB, "empty.parquet")
    new Processing(entityB, "data.parquet").Process(Full)
    intercept[EmptyFullLoadException] {
      new Processing(entityB, "empty.parquet").Process(Full)
    }
    assert(readSilver(outputB).count() === 2)
  }

  test("Empty slice on an already empty destination does not throw") {
    val testId = uniqueId("empty_twice")
    val (entity, output, paths) = createTestEntity(2105, testId)
    writeEmptySlice(paths, "empty.parquet")

    new Processing(entity, "empty.parquet").Process(Full)
    new Processing(entity, "empty.parquet").Process(Full)

    assert(readSilver(output).count() === 0)
  }

  test("Empty slice on a partitioned destination with rows throws") {
    val testId = uniqueId("empty_partitioned")
    val (entity, output, paths) = createTestEntity(2106, testId, hasPartition = true)
    writeSlice(paths, "data.parquet", Seq(1, 2), testId)
    writeEmptySlice(paths, "empty.parquet")
    new Processing(entity, "data.parquet").Process(Full)

    intercept[EmptyFullLoadException] {
      new Processing(entity, "empty.parquet").Process(Full)
    }
    assert(readSilver(output).count() === 2)
  }

  test("Catalog bronze and catalog silver: unknown slice does not wipe silver") {
    import spark.implicits._

    val testId = uniqueId("empty_catalog")
    val bronzeDb = s"tdb_b_${Math.abs(testId.hashCode) % 1000000}"
    val bronzeTable = s"$bronzeDb.bronze_table"
    val (entity, output, _) =
      createTestEntity(2107, testId, useCatalog = true, bronzeTable = Some(bronzeTable))
    val filenameField = s"${randomPrefix}source_filename"
    val silverDb = s"test_db_$testId"

    try {
      spark.sql(s"DROP DATABASE IF EXISTS `$bronzeDb` CASCADE")
      spark.sql(s"DROP DATABASE IF EXISTS `$silverDb` CASCADE")
      spark.sql(s"CREATE DATABASE `$bronzeDb`")
      Seq((1, "a", testId, "sliceA"), (2, "b", testId, "sliceA"))
        .toDF("ID", "name", "test_id", filenameField)
        .write.format("delta").saveAsTable(bronzeTable)

      new Processing(entity, "sliceA").Process(Full)
      assert(output.silver.isInstanceOf[TableLocation])
      assert(readSilver(output).count() === 2)

      intercept[EmptyFullLoadException] {
        new Processing(entity, "sliceDoesNotExist").Process(Full)
      }
      assert(readSilver(output).count() === 2, "Silver must stay intact")
    } finally {
      spark.sql(s"DROP DATABASE IF EXISTS `$bronzeDb` CASCADE")
      spark.sql(s"DROP DATABASE IF EXISTS `$silverDb` CASCADE")
    }
  }

  private def withParquetSilverTable(testId: String)(body: (Entity, Paths, String) => Unit): Unit = {
    import spark.implicits._
    val (entity, _, paths) = createTestEntity(2108, testId, useCatalog = true)
    val silverDb = s"test_db_$testId"
    val table = s"$silverDb.test_table"
    try {
      spark.sql(s"DROP DATABASE IF EXISTS `$silverDb` CASCADE")
      spark.sql(s"CREATE DATABASE `$silverDb`")
      Seq((1, "a", testId), (2, "b", testId)).toDF("ID", "name", "test_id")
        .write.format("parquet").saveAsTable(table)
      body(entity, paths, table)
    } finally {
      spark.sql(s"DROP DATABASE IF EXISTS `$silverDb` CASCADE")
    }
  }

  test("Full load with an empty slice onto an existing non-Delta table throws and leaves it") {
    val testId = uniqueId("empty_nondelta")
    withParquetSilverTable(testId) { (entity, paths, table) =>
      writeEmptySlice(paths, "empty.parquet")
      intercept[NotADeltaTableException] {
        new Processing(entity, "empty.parquet").Process(Full)
      }
      assert(spark.read.table(table).count() === 2)
    }
  }

  private def assertParquetTableIntact(table: String): Unit = {
    assert(spark.sessionState.catalog
      .getTableMetadata(spark.sessionState.sqlParser.parseTableIdentifier(table))
      .provider === Some("parquet"))
    assert(spark.read.table(table).select("ID").collect().map(_.getInt(0)).toSet === Set(1, 2))
  }

  // By name: a strategy object can only be initialised once the Spark session exists.
  Seq[(String, () => ProcessStrategy)]("merge" -> (() => Merge), "historic" -> (() => Historic))
    .foreach { case (name, strategy) =>
    test(s"$name onto an existing non-Delta table throws instead of diverting to Full") {
      val testId = uniqueId(s"${name}_nondelta")
      withParquetSilverTable(testId) { (entity, paths, table) =>
        writeSlice(paths, "data.parquet", Seq(5, 6, 7), testId)
        intercept[NotADeltaTableException] {
          new Processing(entity, "data.parquet").Process(strategy())
        }
        assertParquetTableIntact(table)
      }
    }

    test(s"$name onto an existing view throws and leaves the view") {
      val testId = uniqueId(s"${name}_view")
      val (entity, output, paths) = createTestEntity(2112, testId, useCatalog = true)
      try {
        spark.sql(s"CREATE DATABASE `test_db_$testId`")
        spark.sql(s"CREATE VIEW ${sqlName(output)} AS SELECT 1 AS ID")
        writeSlice(paths, "data.parquet", Seq(5), testId)
        intercept[NotADeltaTableException] {
          new Processing(entity, "data.parquet").Process(strategy())
        }
        assert(spark.catalog.getTable(sqlName(output)).tableType === "VIEW")
        assert(ids(output) === Set(1))
      } finally dropTestDatabase(testId)
    }
  }

  test("Full load with rows onto an existing non-Delta table throws and leaves it") {
    val testId = uniqueId("rows_nondelta")
    withParquetSilverTable(testId) { (entity, paths, table) =>
      writeSlice(paths, "data.parquet", Seq(5, 6, 7), testId)
      val ex = intercept[NotADeltaTableException] {
        new Processing(entity, "data.parquet").Process(Full)
      }
      assert(ex.getMessage.contains(s"Destination table '$table' exists"))
      assertParquetTableIntact(table)
    }
  }

  test("Partitioned full load onto an existing non-Delta table throws and leaves it") {
    import spark.implicits._
    val testId = uniqueId("rows_nondelta_partitioned")
    val (entity, output, paths) =
      createTestEntity(2109, testId, useCatalog = true, partitionOnSource = true)
    try {
      spark.sql(s"CREATE DATABASE `test_db_$testId`")
      Seq((1, "A"), (2, "B")).toDF("ID", "region")
        .write.format("parquet").partitionBy("region").saveAsTable(sqlName(output))
      writeRegionSlice(paths, "one.parquet", Seq((3, "B")), testId)
      intercept[NotADeltaTableException] {
        new Processing(entity, "one.parquet").Process(Full)
      }
      assertParquetTableIntact(sqlName(output))
    } finally dropTestDatabase(testId)
  }

  test("A three part table name is still rejected as an invalid name") {
    val testId = uniqueId("three_part")
    withParquetSilverTable(testId) { (_, paths, table) =>
      val silver = Seq(s""" "silver_table": "spark_catalog.$table" """)
      val (entity, _, _) = createTestEntity(2108, testId, entitySettings = silver)
      writeSlice(paths, "data.parquet", Seq(5), testId)
      intercept[IllegalArgumentException] {
        new Processing(entity, "data.parquet").Process(Full)
      }
      assertParquetTableIntact(table)
    }
  }

  test("The destination check starts no Spark jobs") {
    val testId = uniqueId("check_cost")
    val (entity, output, paths) = createTestEntity(2110, testId, useCatalog = true)
    try {
      writeSlice(paths, "data.parquet", Seq(1, 2), testId)
      def check(): Unit = Full.refuseNonDeltaDestination(output.silver)(spark)

      assert(jobsStartedBy(check()) === 0, "missing schema")
      new Processing(entity, "data.parquet").Process(Full)
      org.apache.spark.sql.delta.DeltaLog.clearCache()
      assert(jobsStartedBy(check()) === 0, "existing Delta table")
    } finally dropTestDatabase(testId)

    // A refused load does not get as far as reading the slice. The strategy is called directly:
    // Processing.Process also flushes the logs, which is a job of its own.
    val parquetId = uniqueId("refusal_cost")
    withParquetSilverTable(parquetId) { (entity, paths, _) =>
      writeSlice(paths, "data.parquet", Seq(5), parquetId)
      val jobs = jobsStartedBy {
        intercept[NotADeltaTableException] {
          Full.Process(new Processing(entity, "data.parquet"))(spark)
        }
        ()
      }
      assert(jobs === 0)
    }
  }

  test("Full load repairs a Delta table whose files are gone") {
    val testId = uniqueId("files_gone")
    val (entity, output, paths) = createTestEntity(2111, testId, useCatalog = true)
    try {
      writeSlice(paths, "data.parquet", Seq(1, 2), testId)
      new Processing(entity, "data.parquet").Process(Full)
      val location = spark.sql(s"DESCRIBE DETAIL ${sqlName(output)}").select("location")
        .head().getString(0)
      org.apache.commons.io.FileUtils.deleteDirectory(new java.io.File(new java.net.URI(location)))
      org.apache.spark.sql.delta.DeltaLog.clearCache()

      new Processing(entity, "data.parquet").Process(Full)

      assert(ids(output) === Set(1, 2))
    } finally dropTestDatabase(testId)
  }

  // ---- Partition overwrite mode and liquid clustering (#80) ----

  private val overwriteModeKey = "spark.sql.sources.partitionOverwriteMode"

  private def withDynamicSessionConf(body: => Unit): Unit = {
    val previous = spark.conf.getOption(overwriteModeKey)
    spark.conf.set(overwriteModeKey, "dynamic")
    try body
    finally previous match {
      case Some(value) => spark.conf.set(overwriteModeKey, value)
      case None        => spark.conf.unset(overwriteModeKey)
    }
  }

  // Query execution events are delivered asynchronously.
  private def awaitListeners(): Unit = {
    val context = spark.sparkContext
    val bus = context.getClass.getMethod("listenerBus").invoke(context)
    bus.getClass.getMethod("waitUntilEmpty").invoke(bus)
    ()
  }

  // The partitionOverwriteMode option of every path or table overwrite that body executes, None
  // when the option was not passed. Open source Delta ignores the mode on unpartitioned tables,
  // so the resulting rows cannot show which mode was used. Writes nested inside a saveAsTable
  // are not recorded.
  private def overwriteModes(body: => Unit): Seq[Option[String]] = {
    val modes = new java.util.concurrent.ConcurrentLinkedQueue[Option[String]]()
    def record(options: scala.collection.Map[String, String]): Unit = {
      modes.add(options.collectFirst {
        case (key, value) if key.equalsIgnoreCase("partitionOverwriteMode") => value
      })
      ()
    }
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit =
        qe.analyzed match {
          case command: SaveIntoDataSourceCommand => record(command.options)
          case command: CreateTableAsSelect       => record(command.writeOptions)
          case command: ReplaceTableAsSelect      => record(command.writeOptions)
          case _                                  =>
        }
      override def onFailure(funcName: String, qe: QueryExecution, error: Exception): Unit = ()
    }
    awaitListeners()
    spark.listenerManager.register(listener)
    try {
      body
      awaitListeners()
    } finally spark.listenerManager.unregister(listener)
    modes.toArray(Array.empty[Option[String]]).toSeq
  }

  private val static = Seq(Some("static"))
  private val dynamic = Seq(Some("dynamic"))

  private def writeRegionSlice(
      paths: Paths,
      slice: String,
      rows: Seq[(Int, String)],
      testId: String
  ): Unit = {
    import spark.implicits._
    rows.map { case (id, region) => (id, region, testId) }.toDF("ID", "region", "test_id")
      .write.mode("overwrite").parquet(s"${paths.bronzepath}/$slice")
  }

  private def ids(output: Output): Set[Int] =
    readSilver(output).select("ID").collect().map(_.get(0).toString.toInt).toSet

  private def sqlName(output: Output): String = output.silver match {
    case PathLocation(path)  => s"delta.`$path`"
    case TableLocation(name) => name
  }

  private def silverDetail(output: Output, column: String): Seq[String] =
    spark.sql(s"DESCRIBE DETAIL ${sqlName(output)}").select(column).head().getSeq[String](0).toSeq

  private def dropTestDatabase(testId: String): Unit = {
    spark.sql(s"DROP DATABASE IF EXISTS `test_db_$testId` CASCADE")
    ()
  }

  Seq(false, true).foreach { useCatalog =>
    val location = if (useCatalog) "table" else "path"

    test(
      s"Unpartitioned full load replaces everything with a dynamic session conf ($location)",
      RepeatedVariant.when(!useCatalog): _*
    ) {
      val testId = uniqueId(s"static_$location")
      val (entity, output, paths) =
        createTestEntity(2200, testId, useCatalog = useCatalog, partitionOnSource = false)
      try withDynamicSessionConf {
        writeRegionSlice(paths, "one.parquet", Seq((1, "A"), (2, "B")), testId)
        writeRegionSlice(paths, "two.parquet", Seq((3, "B")), testId)
        assert(overwriteModes(new Processing(entity, "one.parquet").Process(Full)) === static)
        assert(overwriteModes(new Processing(entity, "two.parquet").Process(Full)) === static)
        assert(ids(output) === Set(3))
      }
      finally dropTestDatabase(testId)
    }

    test(
      s"Partitioned entity keeps partitions that are absent from the slice ($location)",
      RepeatedVariant.when(!useCatalog): _*
    ) {
      val testId = uniqueId(s"keep_$location")
      val (entity, output, paths) =
        createTestEntity(2201, testId, useCatalog = useCatalog, partitionOnSource = true)
      try withDynamicSessionConf {
        writeRegionSlice(paths, "one.parquet", Seq((1, "A"), (2, "B")), testId)
        writeRegionSlice(paths, "two.parquet", Seq((3, "B")), testId)
        assert(overwriteModes(new Processing(entity, "one.parquet").Process(Full)) === dynamic)
        assert(overwriteModes(new Processing(entity, "two.parquet").Process(Full)) === dynamic)
        assert(ids(output) === Set(1, 3))
      }
      finally dropTestDatabase(testId)
    }

    test(
      s"Unpartitioned entity on a partitioned table keeps absent partitions ($location)",
      RepeatedVariant.when(!useCatalog): _*
    ) {
      val testId = uniqueId(s"was_partitioned_$location")
      val (partitioned, output, paths) =
        createTestEntity(2202, testId, useCatalog = useCatalog, partitionOnSource = true)
      val (unpartitioned, _, _) = createTestEntity(2202, testId, useCatalog = useCatalog)
      try withDynamicSessionConf {
        writeRegionSlice(paths, "one.parquet", Seq((1, "A"), (2, "B")), testId)
        writeRegionSlice(paths, "two.parquet", Seq((3, "B")), testId)
        new Processing(partitioned, "one.parquet").Process(Full)
        val modes = overwriteModes(new Processing(unpartitioned, "two.parquet").Process(Full))
        assert(modes === dynamic)
        assert(ids(output) === Set(1, 3))
        assert(silverDetail(output, "partitionColumns") === Seq("region"))
      }
      finally dropTestDatabase(testId)
    }

    test(s"Full load onto a clustered open source Delta table replaces the rows ($location)") {
      val testId = uniqueId(s"clustered_$location")
      val (entity, output, paths) = createTestEntity(2203, testId, useCatalog = useCatalog)
      try {
        writeRegionSlice(paths, "one.parquet", Seq((1, "A"), (2, "B")), testId)
        writeRegionSlice(paths, "two.parquet", Seq((3, "B")), testId)
        new Processing(entity, "one.parquet").Process(Full)
        spark.sql(s"ALTER TABLE ${sqlName(output)} CLUSTER BY (ID)")
        assert(silverDetail(output, "clusteringColumns") === Seq("ID"))
        new Processing(entity, "two.parquet").Process(Full)
        assert(ids(output) === Set(3))
      } finally dropTestDatabase(testId)
    }
  }

  Seq(false, true).foreach { useCatalog =>
    Seq(false, true).foreach { clustered =>
      val location = if (useCatalog) "table" else "path"
      val kind = if (clustered) "a clustered" else "an unpartitioned"

      test(s"Partitioned entity on $kind $location throws a clear error and keeps the rows") {
        val testId = uniqueId(s"mismatch_${location}_$clustered")
        val (unpartitioned, output, paths) =
          createTestEntity(2204, testId, useCatalog = useCatalog)
        val (partitioned, _, _) =
          createTestEntity(2204, testId, useCatalog = useCatalog, partitionOnSource = true)
        try {
          writeRegionSlice(paths, "one.parquet", Seq((1, "A"), (2, "B")), testId)
          writeRegionSlice(paths, "two.parquet", Seq((3, "B")), testId)
          new Processing(unpartitioned, "one.parquet").Process(Full)
          if (clustered) spark.sql(s"ALTER TABLE ${sqlName(output)} CLUSTER BY (ID)")

          val ex = intercept[PartitionMismatchException] {
            new Processing(partitioned, "two.parquet").Process(Full)
          }

          val target = output.silver match {
            case PathLocation(path)  => path
            case TableLocation(name) => name
          }
          Seq(
            "Entity 2204",
            partitioned.Name,
            target,
            "partition column(s) region",
            "No data was written",
            "recreate the table",
            "defaultClusterByAuto"
          ).foreach(part => assert(ex.getMessage.contains(part), s"message should mention $part"))
          assert(!ex.getMessage.contains("would be created"))
          assert(ex.getCause != null)
          assert(ex.getMessage.contains(ex.getCause.getMessage))
          assert(ids(output) === Set(1, 2))
        } finally dropTestDatabase(testId)
      }
    }
  }

  test("A schema mismatch on a partitioned entity is not reported as a partition mismatch") {
    import spark.implicits._
    val testId = uniqueId("schema_mismatch")
    val (entity, output, paths) = createTestEntity(2209, testId, partitionOnSource = true)
    writeRegionSlice(paths, "one.parquet", Seq((1, "A"), (2, "B")), testId)
    new Processing(entity, "one.parquet").Process(Full)
    Seq((3, "B", testId, "new")).toDF("ID", "region", "test_id", "extra")
      .write.mode("overwrite").parquet(s"${paths.bronzepath}/two.parquet")

    val ex = intercept[org.apache.spark.sql.AnalysisException] {
      new Processing(entity, "two.parquet").Process(Full)
    }

    assert(ex.getMessage.contains("schema mismatch"))
    assert(ids(output) === Set(1, 2))
  }

  // ---- Empty slices and partitioned destinations (#84, #89) ----

  private def warningsOf(body: => Unit): Seq[String] = {
    import org.apache.logging.log4j.LogManager
    import org.apache.logging.log4j.core.{ LogEvent, Logger => CoreLogger }
    import org.apache.logging.log4j.core.appender.AbstractAppender
    import org.apache.logging.log4j.core.config.Property

    val messages = new java.util.concurrent.ConcurrentLinkedQueue[String]()
    val appender =
      new AbstractAppender("FullWarnings", null, null, true, Property.EMPTY_ARRAY) {
        override def append(event: LogEvent): Unit = {
          messages.add(event.getMessage.getFormattedMessage)
          ()
        }
      }
    val logger = LogManager.getLogger(Full.getClass).asInstanceOf[CoreLogger]
    appender.start()
    logger.addAppender(appender)
    try body
    finally {
      logger.removeAppender(appender)
      appender.stop()
    }
    messages.toArray(Array.empty[String]).toSeq.filter(_.startsWith("Empty slice"))
  }

  private val allowEmpty = Seq(""""allow_empty_full_load": true""")

  private def regions(output: Output): Set[(Int, String)] =
    readSilver(output).select("ID", "region").collect()
      .map(row => (row.get(0).toString.toInt, row.getString(1))).toSet

  Seq(false, true).foreach { useCatalog =>
    val location = if (useCatalog) "table" else "path"

    Seq("full", "merge", "historic").foreach { processType =>
      test(
        s"Empty first slice of $processType creates a partitioned table ($location)",
        RepeatedVariant.when(!useCatalog): _*
      ) {
        val testId = uniqueId(s"empty_first_${processType}_$location")
        val (entity, output, paths) = createTestEntity(
          2300, testId, useCatalog = useCatalog, partitionOnSource = true,
          processType = processType)
        try {
          assert(entity.ProcessType.Name === processType)
          writeRegionSlice(paths, "empty.parquet", Seq.empty, testId)
          writeRegionSlice(paths, "data.parquet", Seq((1, "A"), (2, "B")), testId)

          new Processing(entity, "empty.parquet").Process()
          assert(silverDetail(output, "partitionColumns") === Seq("region"))
          assert(readSilver(output).count() === 0)

          new Processing(entity, "data.parquet").Process()
          assert(silverDetail(output, "partitionColumns") === Seq("region"))
          assert(regions(output) === Set((1, "A"), (2, "B")))
        } finally dropTestDatabase(testId)
      }
    }

    test(
      s"Empty first slice keeps the order of several partition columns ($location)",
      RepeatedVariant.when(!useCatalog): _*
    ) {
      val testId = uniqueId(s"empty_first_two_$location")
      val (entity, output, paths) = createTestEntity(
        2304, testId, useCatalog = useCatalog, partitionOnSource = true,
        extraColumns = Seq("""{"name": "test_id", "fieldroles": ["partition"]}"""))
      try {
        writeRegionSlice(paths, "empty.parquet", Seq.empty, testId)
        writeRegionSlice(paths, "data.parquet", Seq((1, "A"), (2, "B")), testId)

        new Processing(entity, "empty.parquet").Process(Full)
        assert(silverDetail(output, "partitionColumns") === Seq("region", "test_id"))

        new Processing(entity, "data.parquet").Process(Full)
        assert(silverDetail(output, "partitionColumns") === Seq("region", "test_id"))
        assert(regions(output) === Set((1, "A"), (2, "B")))
      } finally dropTestDatabase(testId)
    }

    Seq(true, false).foreach { entityPartitioned =>
      val who = if (entityPartitioned) "partitioned" else "unpartitioned"

      test(
        s"Allowed empty slice keeps a partitioned table, $who entity ($location)",
        RepeatedVariant.when(!useCatalog): _*
      ) {
        val testId = uniqueId(s"allowed_${who}_$location")
        val (creator, output, paths) = createTestEntity(
          2301, testId, useCatalog = useCatalog, partitionOnSource = true,
          entitySettings = allowEmpty)
        val (entity, _, _) = createTestEntity(
          2301, testId, useCatalog = useCatalog, partitionOnSource = entityPartitioned,
          entitySettings = allowEmpty)
        try {
          writeRegionSlice(paths, "data.parquet", Seq((1, "A"), (2, "B")), testId)
          writeRegionSlice(paths, "empty.parquet", Seq.empty, testId)
          writeRegionSlice(paths, "next.parquet", Seq((3, "B")), testId)
          new Processing(creator, "data.parquet").Process(Full)

          val warnings = warningsOf {
            new Processing(entity, "empty.parquet").Process(Full)
            ()
          }
          assert(regions(output) === Set((1, "A"), (2, "B")))
          assert(warnings.size === 1)
          assert(warnings.head.contains("a partitioned table keeps its existing rows"))
          assert(!warnings.head.contains("0 rows"))

          new Processing(entity, "next.parquet").Process(Full)
          assert(regions(output) === Set((1, "A"), (3, "B")))
          assert(silverDetail(output, "partitionColumns") === Seq("region"))
        } finally dropTestDatabase(testId)
      }
    }

    // Such a table could be left behind by an empty first slice in earlier versions.
    Seq(Seq((1, "A"), (2, "B")), Seq.empty[(Int, String)]).foreach { rows =>
      test(s"Empty slice of a partitioned entity onto an unpartitioned table with " +
        s"${rows.size} rows reports a partition mismatch ($location)") {
        val testId = uniqueId(s"legacy_${rows.size}_$location")
        val (creator, output, paths) =
          createTestEntity(2302, testId, useCatalog = useCatalog, entitySettings = allowEmpty)
        val (entity, _, _) = createTestEntity(
          2302, testId, useCatalog = useCatalog, partitionOnSource = true,
          entitySettings = allowEmpty)
        try {
          writeRegionSlice(paths, "data.parquet", rows, testId)
          writeRegionSlice(paths, "empty.parquet", Seq.empty, testId)
          new Processing(creator, "data.parquet").Process(Full)
          val version = spark.sql(s"DESCRIBE HISTORY ${sqlName(output)}").count()

          intercept[PartitionMismatchException] {
            new Processing(entity, "empty.parquet").Process(Full)
          }
          assert(regions(output) === rows.toSet)
          assert(spark.sql(s"DESCRIBE HISTORY ${sqlName(output)}").count() === version)
        } finally dropTestDatabase(testId)
      }
    }
  }

  test("The warning for an emptied unpartitioned table says 0 rows") {
    val testId = uniqueId("allowed_warning")
    val (entity, output, paths) = createTestEntity(2303, testId, entitySettings = allowEmpty)
    writeSlice(paths, "data.parquet", Seq(1, 2), testId)
    writeEmptySlice(paths, "empty.parquet")
    new Processing(entity, "data.parquet").Process(Full)

    val warnings = warningsOf {
      new Processing(entity, "empty.parquet").Process(Full)
      ()
    }

    assert(readSilver(output).count() === 0)
    assert(warnings.size === 1)
    assert(warnings.head.contains("with 0 rows"))
  }

  test("Partition mismatch is recognised by its text or code, also when nested in a cause") {
    // Text as raised by Databricks for a partitioned write onto a clustered table.
    val databricks = new RuntimeException(
      "[_LEGACY_ERROR_TEMP_DELTA_0007] Partition columns do not match the partition columns " +
        "of the table. Given: [`region`] Table: []"
    )
    assert(Full.isPartitionMismatch(databricks))
    assert(Full.isPartitionMismatch(new RuntimeException("Job aborted", databricks)))
    assert(Full.isPartitionMismatch(new RuntimeException(null: String, databricks)))
    assert(Full.isPartitionMismatch(new RuntimeException(
      "[DELTA_CLUSTERING_WITH_DYNAMIC_PARTITION_OVERWRITE] Dynamic partition overwrite mode " +
        "is not allowed for Delta table with Liquid clustering.")))
    assert(!Full.isPartitionMismatch(new RuntimeException(
      "[_LEGACY_ERROR_TEMP_DELTA_0007] A schema mismatch detected when writing")))
    assert(!Full.isPartitionMismatch(new RuntimeException(null: String)))
  }

  Seq("merge", "historic").foreach { processType =>
    test(s"First run of $processType with an unpartitioned entity creates the table") {
      val testId = uniqueId(s"first_$processType")
      val (entity, output, paths) =
        createTestEntity(2205, testId, useCatalog = true, processType = processType)
      try withDynamicSessionConf {
        assert(entity.ProcessType.Name === processType)
        writeRegionSlice(paths, "one.parquet", Seq((1, "A"), (2, "B")), testId)
        assert(overwriteModes(new Processing(entity, "one.parquet").Process()) === static)
        assert(ids(output) === Set(1, 2))
        assert(silverDetail(output, "partitionColumns").isEmpty)
      }
      finally dropTestDatabase(testId)
    }
  }

  test("Full load onto an existing view throws and leaves the view and its source") {
    val testId = uniqueId("view_target")
    val (entity, output, paths) = createTestEntity(2206, testId, useCatalog = true)
    try {
      spark.sql(s"CREATE DATABASE `test_db_$testId`")
      val source = s"test_db_$testId.view_source"
      spark.range(1, 2).toDF("ID").write.format("delta").saveAsTable(source)
      spark.sql(s"CREATE VIEW ${sqlName(output)} AS SELECT ID FROM $source")
      writeRegionSlice(paths, "one.parquet", Seq((5, "A")), testId)
      intercept[NotADeltaTableException] {
        new Processing(entity, "one.parquet").Process(Full)
      }
      assert(spark.catalog.getTable(sqlName(output)).tableType === "VIEW")
      assert(ids(output) === Set(1))
      assert(spark.read.table(source).count() === 1)
    } finally dropTestDatabase(testId)
  }

  private def withCurrentDatabase(database: String)(body: => Unit): Unit = {
    val previous = spark.catalog.currentDatabase
    spark.sql(s"CREATE DATABASE IF NOT EXISTS $database")
    spark.catalog.setCurrentDatabase(database)
    try body
    finally {
      spark.catalog.setCurrentDatabase(previous)
      if (database != "default") spark.sql(s"DROP DATABASE IF EXISTS $database CASCADE")
      ()
    }
  }

  // An unpartitioned entity loads region B onto a real table with regions A and B, while a temp
  // view with the same one-part name hides that table from unqualified catalog lookups.
  private def loadWithShadowingView(
      partitionedTable: Boolean,
      database: String
  ): (Seq[Option[String]], Set[Int]) = {
    val testId = uniqueId("shadow_view")
    val table = s"shadow_$testId"
    val silver = Seq(s""" "silver_table": "$table" """)
    val (first, _, paths) = createTestEntity(
      2207, testId, entitySettings = silver, partitionOnSource = partitionedTable)
    val (unpartitioned, _, _) = createTestEntity(2207, testId, entitySettings = silver)
    var result: (Seq[Option[String]], Set[Int]) = (Seq.empty, Set.empty)
    withCurrentDatabase(database) {
      try {
        writeRegionSlice(paths, "one.parquet", Seq((1, "A"), (2, "B")), testId)
        writeRegionSlice(paths, "two.parquet", Seq((3, "B")), testId)
        new Processing(first, "one.parquet").Process(Full)
        spark.range(1).createOrReplaceTempView(table)

        val modes = overwriteModes(new Processing(unpartitioned, "two.parquet").Process(Full))

        val rows = spark.table(s"spark_catalog.$database.$table").select("ID").collect()
        result = (modes, rows.map(_.get(0).toString.toInt).toSet)
      } finally {
        spark.catalog.dropTempView(table)
        spark.sql(s"DROP TABLE IF EXISTS spark_catalog.$database.$table")
        ()
      }
    }
    result
  }

  Seq("default", "shadow_current_db").foreach { database =>
    test(s"A shadowing temp view does not hide a partitioned table ($database)") {
      assert(loadWithShadowingView(partitionedTable = true, database) === ((dynamic, Set(1, 3))))
    }

    test(s"A shadowing temp view does not change the mode of an unpartitioned table ($database)") {
      assert(loadWithShadowingView(partitionedTable = false, database) === ((static, Set(3))))
    }
  }

  test("A shadowing temp view does not stand in for the destination of an empty slice") {
    val testId = uniqueId("shadow_empty")
    val table = s"shadow_$testId"
    val silver = Seq(s""" "silver_table": "$table" """)
    val (entity, _, paths) = createTestEntity(2209, testId, entitySettings = silver)
    try {
      writeSlice(paths, "data.parquet", Seq(1, 2), testId)
      writeEmptySlice(paths, "empty.parquet")
      new Processing(entity, "data.parquet").Process(Full)
      spark.range(0).createOrReplaceTempView(table)

      intercept[EmptyFullLoadException] {
        new Processing(entity, "empty.parquet").Process(Full)
      }
      assert(spark.read.table(s"spark_catalog.default.$table").count() === 2)
    } finally {
      spark.catalog.dropTempView(table)
      spark.sql(s"DROP TABLE IF EXISTS spark_catalog.default.$table")
      ()
    }
  }

  test("A failing partition lookup falls back to dynamic mode and the load succeeds") {
    // Delta accepts a relative path for reading and writing, but not as delta.`path`.
    val testId = uniqueId("lookup_fails")
    val workingDirectory = java.nio.file.Paths.get("").toAbsolutePath
    val environment = override_env.copy(root_folder =
      workingDirectory.relativize(java.nio.file.Paths.get(testBasePath)).toString)
    val (partitioned, output, paths) = createTestEntity(
      2208, testId, partitionOnSource = true, environment = Some(environment))
    val (unpartitioned, _, _) =
      createTestEntity(2208, testId, environment = Some(environment))
    writeRegionSlice(paths, "one.parquet", Seq((1, "A"), (2, "B")), testId)
    writeRegionSlice(paths, "two.parquet", Seq((3, "B")), testId)
    new Processing(partitioned, "one.parquet").Process(Full)
    val path = output.silver.asInstanceOf[PathLocation].path
    assert(!new java.io.File(path).isAbsolute)
    intercept[org.apache.spark.sql.AnalysisException](spark.catalog.listColumns(s"delta.`$path`"))

    val modes = overwriteModes(new Processing(unpartitioned, "two.parquet").Process(Full))

    assert(modes === dynamic)
    assert(ids(output) === Set(1, 3))
  }

  // Counts only the jobs of this thread's job group, so unrelated jobs cannot interfere.
  private def jobsStartedBy(body: => Unit): Int = {
    val group = uniqueId("lookup_jobs")
    val jobs = new java.util.concurrent.atomic.AtomicInteger
    val listener = new SparkListener {
      override def onJobStart(job: SparkListenerJobStart): Unit = {
        if (Option(job.properties).exists(_.getProperty("spark.jobGroup.id") == group)) {
          jobs.incrementAndGet()
        }
        ()
      }
    }
    spark.sparkContext.addSparkListener(listener)
    spark.sparkContext.setJobGroup(group, group)
    try {
      body
      awaitListeners()
    } finally {
      spark.sparkContext.clearJobGroup()
      spark.sparkContext.removeSparkListener(listener)
    }
    jobs.get
  }

  test("The partition lookup starts no Spark jobs") {
    import spark.implicits._
    val testId = uniqueId("lookup_cost")
    val path = s"$testBasePath/silver/$testId"
    val oneName = s"one_$testId"
    val database = s"test_db_$testId"
    val twoName = s"$database.two_part"
    val data = Seq((1, "A")).toDF("ID", "region")
    try {
      spark.sql(s"CREATE DATABASE `$database`")
      for (partitioned <- Seq(true, false)) {
        def writer = {
          val base = data.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
          if (partitioned) base.partitionBy("region") else base
        }
        writer.save(path)
        writer.saveAsTable(oneName)
        writer.saveAsTable(twoName)

        Seq(PathLocation(path), TableLocation(oneName), TableLocation(twoName)).foreach { target =>
          org.apache.spark.sql.delta.DeltaLog.clearCache()
          var answer = !partitioned
          val jobs = jobsStartedBy { answer = Full.destinationIsPartitioned(target)(spark) }
          assert(answer === partitioned, s"for $target")
          assert(jobs === 0, s"for $target")
        }
      }
    } finally {
      spark.sql(s"DROP TABLE IF EXISTS $oneName")
      dropTestDatabase(testId)
    }
  }

  private def withStubCatalog(body: => Unit): Unit = {
    val catalog = spark.catalog.currentCatalog()
    val database = spark.catalog.currentDatabase
    spark.conf.set("spark.sql.catalog.lookup_stub", classOf[PartitionedStubCatalog].getName)
    try {
      spark.catalog.setCurrentCatalog("lookup_stub")
      spark.catalog.setCurrentDatabase(PartitionedStubCatalog.Database)
      body
    } finally {
      spark.catalog.setCurrentCatalog(catalog)
      spark.catalog.setCurrentDatabase(database)
      spark.conf.unset("spark.sql.catalog.lookup_stub")
    }
  }

  test("Table names are looked up in the current catalog, not first in spark_catalog") {
    import spark.implicits._
    val db = PartitionedStubCatalog.Database
    val table = PartitionedStubCatalog.Table
    try {
      spark.sql(s"CREATE DATABASE IF NOT EXISTS $db")
      Seq((1, "A")).toDF("ID", "region").write.format("delta").saveAsTable(s"$db.$table")
      assert(!Full.destinationIsPartitioned(TableLocation(s"$db.$table"))(spark))

      withStubCatalog {
        assert(Full.destinationIsPartitioned(TableLocation(s"$db.$table"))(spark))
        assert(Full.destinationIsPartitioned(TableLocation(table))(spark))
        // Only in the stub catalog nothing exists under this name.
        assert(!Full.destinationIsPartitioned(TableLocation(s"$db.missing"))(spark))
      }
    } finally {
      spark.sql(s"DROP DATABASE IF EXISTS $db CASCADE")
      ()
    }
  }

  test("A missing table or schema is not partitioned, a failing existence check is assumed to be") {
    val testId = uniqueId("existence")
    assert(!Full.destinationIsPartitioned(TableLocation(s"missing_$testId"))(spark))
    assert(!Full.destinationIsPartitioned(TableLocation(s"missing_$testId.table"))(spark))
    // A hyphen needs quoting, so the existence check itself fails on this name.
    intercept[org.apache.spark.sql.AnalysisException](spark.catalog.tableExists("no-such.table"))
    assert(Full.destinationIsPartitioned(TableLocation("no-such.table"))(spark))
  }

  test("A path containing a backtick is looked up") {
    import spark.implicits._
    val path = s"$testBasePath/silver/${uniqueId("back`tick")}"
    val data = Seq((1, "A")).toDF("ID", "region")
    data.write.format("delta").save(path)
    // False can only come from a real answer: a failing lookup answers true.
    assert(!Full.destinationIsPartitioned(PathLocation(path))(spark))
    data.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
      .partitionBy("region").save(path)
    assert(Full.destinationIsPartitioned(PathLocation(path))(spark))
  }
}
