package datalake.processing

import io.delta.tables.DeltaTable
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.functions._
import org.scalatest.funsuite.AnyFunSuite
import datalake.core.WatermarkData
import datalake.metadata._

/** Runs on tables that hold the hash of the released versions. Those are written with
  * `applyTransforms`, which gives the exact frame a released full load stored. Merge rewrites
  * such rows, Historic converts them before its first load.
  */
class HashMigrationSpec extends AnyFunSuite with SparkSessionTest {

  private val ansi      = "spark.sql.ansi.enabled"
  private val autoMerge = "spark.databricks.delta.schema.autoMerge.enabled"

  private var nextId = 9000

  private def p(column: String): String = s"$randomPrefix$column"

  private def withConf[T](key: String, value: Boolean)(body: => T): T = {
    val before = spark.conf.getOption(key)
    spark.conf.set(key, value.toString)
    try body
    finally
      before match {
        case Some(v) => spark.conf.set(key, v)
        case None    => spark.conf.unset(key)
      }
  }

  private val defaultColumns = """
    { "name": "ID", "fieldroles": ["businesskey"] },
    { "name": "Region", "fieldroles": ["partition"] },
    { "name": "name", "newname": "full_name" }"""

  private def entity(
      processtype: String,
      table: Boolean = false,
      inferDeletes: Boolean = false,
      columns: String = defaultColumns,
      prefix: String = null,
      root: String = ""
  ): Entity = {
    nextId += 1
    val id = nextId
    val silver =
      if (table) s""", "silver_table": "migration_db.t_${id}_${randomPrefix}""""
      else ""
    val settings = new StringMetadataSettings()
    settings.initialize(s"""
    {
      "environment": {
        "name": "DEBUG (MIGRATION TEST)",
        "timezone": "Europe/Amsterdam",
        "root_folder": "${testBasePath.replace("\\", "/")}$root",
        "raw_path": "/$${connection}/$${entity}",
        "bronze_path": "/$${connection}/$${entity}",
        "silver_path": "/$${connection}/$${destination}",
        "systemfield_prefix": "${Option(prefix).getOrElse(randomPrefix)}",
        "output_method": "paths"
      },
      "connections": [{ "name": "test_connection", "enabled": true, "settings": {} }],
      "entities": [{
        "id": $id,
        "name": "migration_${processtype}_$id",
        "enabled": true,
        "connection": "test_connection",
        "processtype": "$processtype",
        "watermark": [
          { "column_name": "SeqNr", "operation": "or", "operation_group": 0,
            "expression": "'$${last_value}'" }
        ],
        "columns": [$columns],
        "settings": { "delete_missing": $inferDeletes $silver },
        "transformations": []
      }]
    }""")
    // override_env sets a random prefix, a test that asks for one uses its own environment.
    val metadata =
      if (prefix == null) new Metadata(settings, override_env) else new Metadata(settings)
    metadata.getEntity(id)
  }

  private def strategy(processtype: String): ProcessStrategy = {
    spark
    if (processtype == "historic") Historic else Merge
  }

  // id, name, note: the region follows from the id, price is zero so both ANSI forms differ.
  private def source(rows: (Int, String, String)*): DataFrame = {
    val values = rows
      .map { case (id, name, note) =>
        val region = if (id % 2 == 0) "even" else "odd"
        def text(s: String) = if (s == null) "CAST(NULL AS STRING)" else s"'$s'"
        s"($id, ${id}L, '$region', ${text(name)}, ${text(note)})"
      }
      .mkString(", ")
    spark
      .sql(s"SELECT * FROM VALUES $values AS t(ID, SeqNr, Region, name, note)")
      .withColumn("price", expr("CAST(0 AS DECIMAL(38,18))"))
  }

  private def slice(e: Entity, df: DataFrame): String = {
    val name = s"slice_${e.Id}_${System.nanoTime()}.parquet"
    df.write.parquet(s"${e.getPaths.bronzepath}/$name")
    name
  }

  private def process(e: Entity, df: DataFrame, s: ProcessStrategy): Unit = {
    // Distinct processing times, Historic finds the closed versions by their ValidTo.
    Thread.sleep(5)
    new Processing(e, slice(e, df)).Process(s)
    ()
  }

  private def read(e: Entity): DataFrame = e.getOutput.silver match {
    case PathLocation(path)  => spark.read.format("delta").load(path)
    case TableLocation(name) => spark.read.table(name)
  }

  private def deltaTable(e: Entity): DeltaTable = e.getOutput.silver match {
    case PathLocation(path)  => DeltaTable.forPath(spark, path)
    case TableLocation(name) => DeltaTable.forName(spark, name)
  }

  // Stores the rows as a released version did with this ANSI mode.
  private def writeOld(e: Entity, df: DataFrame, ansiMode: Boolean): Unit =
    withConf(ansi, ansiMode) {
      val name       = slice(e, df)
      val processing = new Processing(e, name)
      val frame = processing.applyTransforms(
        spark.read.parquet(s"${e.getPaths.bronzepath}/$name"),
        name,
        skipCache = true
      )
      val writer = frame.write.format("delta").mode("append").partitionBy("Region")
      e.getOutput.silver match {
        case PathLocation(path) => writer.save(path)
        case TableLocation(table) =>
          spark.sql("CREATE DATABASE IF NOT EXISTS migration_db")
          writer.saveAsTable(table)
      }
    }

  private def version(e: Entity): Long =
    deltaTable(e).history(1).head().getAs[Long]("version")

  // Everything about the rows except when they were last seen.
  private def contents(e: Entity): Seq[String] = {
    val df = read(e)
    val columns = df.columns.filterNot(c => c == p("lastSeen") || c == p("SourceHash")).sorted
    df.select(columns.map(c => col(s"`$c`")): _*).collect().map(_.toString).sorted.toSeq
  }

  private def rows(e: Entity): Seq[String] = read(e).collect().map(_.toString).sorted.toSeq

  private def hashes(e: Entity): Map[Int, String] = {
    val df      = read(e)
    val current = if (df.columns.contains(p("IsCurrent"))) df.where(col(p("IsCurrent"))) else df
    current.select("ID", p("SourceHash")).collect().map(r => r.getInt(0) -> r.getString(1)).toMap
  }

  private def format(e: Entity): Map[Int, String] =
    hashes(e).map { case (id, hash) =>
      id -> (if (hash == null) "null"
             else if (hash.matches("x1:[0-9a-f]{16}")) "new"
             else if (hash.matches("[0-9a-f]{64}")) "old"
             else "other")
    }

  private def allNew(ids: Int*): Map[Int, String] = ids.map(_ -> "new").toMap

  // The rows a run of this slice changed: Merge takes over the name of the slice, Historic adds
  // a version.
  private def changedBy(e: Entity, df: DataFrame, mode: Boolean = true): Seq[Int] = {
    def state = {
      val silver = read(e)
      val marker =
        if (silver.columns.contains(p("IsCurrent"))) p("ValidFrom") else p("source_filename")
      silver
        .select(col("ID"), col(marker).cast("string"))
        .collect()
        .map(r => (r.getInt(0), r.getString(1)))
        .toSeq
    }
    val before = state
    withConf(ansi, mode)(process(e, df, strategy(e.ProcessType.Name)))
    state.diff(before).map(_._1).sorted
  }

  private def releasedHash(e: Entity, df: DataFrame): String = {
    val name = slice(e, df)
    new Processing(e, name)
      .applyTransforms(
        spark.read.parquet(s"${e.getPaths.bronzepath}/$name"),
        name,
        skipCache = true
      )
      .select(p("SourceHash"))
      .head()
      .getString(0)
  }

  private def setHash(e: Entity, id: Int, hash: String): Unit =
    deltaTable(e).update(
      col("ID") === id,
      Map(p("SourceHash") -> lit(hash).cast("string"))
    )

  // The keys of the rows that are deleted now.
  private def deletedIds(e: Entity): Seq[Int] = {
    val df      = read(e)
    val current = if (df.columns.contains(p("IsCurrent"))) df.where(col(p("IsCurrent"))) else df
    current.where(col(p("deleted"))).select("ID").collect().map(_.getInt(0)).sorted.toSeq
  }

  private val three = Seq((1, "a", "n"), (2, "b", "n"), (3, "c", "n"))

  private def releasedRows(e: Entity): Int =
    read(e).where(s"length(`${p("SourceHash")}`) = 64").count().toInt

  private def marker(e: Entity): Option[String] =
    HashMigration.marker(e.getOutput.silver)(spark)

  private def operations(e: Entity, operation: String): Long =
    deltaTable(e).history().where(col("operation") === operation).count()

  // The messages of an error and of what caused it.
  private def messages(error: Throwable): String =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).take(20).map(_.getMessage).mkString

  private def jobsStarted(body: => Unit): Int = {
    val jobs = new java.util.concurrent.atomic.AtomicInteger
    val listener = new SparkListener {
      override def onJobStart(job: SparkListenerJobStart): Unit = {
        jobs.incrementAndGet()
        ()
      }
    }
    Thread.sleep(2000) // the listener runs asynchronously
    spark.sparkContext.addSparkListener(listener)
    try {
      body
      Thread.sleep(2000)
    } finally spark.sparkContext.removeSparkListener(listener)
    jobs.get
  }

  private def name(e: Entity): String = e.getOutput.silver match {
    case PathLocation(path)  => s"delta.`$path`"
    case TableLocation(name) => name
  }

  private def setMarker(e: Entity, format: String): Unit = {
    spark.sql(
      s"ALTER TABLE ${name(e)} SET TBLPROPERTIES ('${HashMigration.Property}' = '$format')"
    )
    ()
  }

  private def dropMarker(e: Entity): Unit = {
    spark.sql(s"ALTER TABLE ${name(e)} UNSET TBLPROPERTIES ('${HashMigration.Property}')")
    ()
  }

  // One file for each partition, so a merge rewrites rows that its slice does not have.
  private def compact(e: Entity): Unit = {
    deltaTable(e).optimize().executeCompaction()
    ()
  }

  // Makes every change of table properties fail.
  private def withoutProperties[T](body: => T): T = {
    val refuse = new Rule[LogicalPlan] {
      def apply(plan: LogicalPlan): LogicalPlan =
        if (plan.nodeName == "SetTableProperties") sys.error("properties refused") else plan
    }
    spark.experimental.extraOptimizations = Seq(refuse)
    try body
    finally spark.experimental.extraOptimizations = Nil
  }

  private def currentCount(e: Entity): Long = read(e).where(col(p("IsCurrent"))).count()

  private val changedSecond = Seq((1, "a", "n"), (2, "B", "n"), (3, "c", "n"))

  for {
    table  <- Seq(false, true)
    evolve <- Seq(true, false)
  } {
    val where = s"a ${if (table) "table" else "path"}, autoMerge $evolve"

    test(
      s"historic converts an old table on $where without new versions, only once",
      RepeatedVariant.when(table == evolve): _*
    ) {
      val e = entity("historic", table)
      writeOld(e, source(three: _*), ansiMode = false)

      withConf(autoMerge, evolve) {
        val before = contents(e)
        changedBy(e, source(three: _*)) shouldBe empty
        contents(e) shouldBe before
        format(e) shouldBe allNew(1, 2, 3)
        marker(e) shouldBe Some("x1")
        operations(e, "UPDATE") shouldBe 1

        val converted = hashes(e)
        changedBy(e, source(three: _*)) shouldBe empty
        hashes(e) shouldBe converted
        operations(e, "UPDATE") shouldBe 1

        changedBy(e, source(changedSecond: _*)) shouldBe Seq(2)
        currentCount(e) shouldBe 3
        read(e).count() shouldBe 4
      }
    }

    test(s"merge rewrites an old table on $where once", RepeatedVariant.when(table == evolve): _*) {
      val e = entity("merge", table)
      writeOld(e, source(three: _*), ansiMode = false)

      withConf(autoMerge, evolve) {
        // The rows carry the name of the slice that wrote them, which moves this one time.
        changedBy(e, source(three: _*)) shouldBe Seq(1, 2, 3)
        format(e) shouldBe allNew(1, 2, 3)
        changedBy(e, source(three: _*)) shouldBe empty
        changedBy(e, source(changedSecond: _*)) shouldBe Seq(2)
        marker(e) shouldBe None
        operations(e, "UPDATE") shouldBe 0
      }
    }
  }

  test("historic converts every current row, also those the slice does not have") {
    val e = entity("historic")
    writeOld(e, source(three: _*), ansiMode = false)

    // A new key in one partition: the merge compares no stored row.
    process(e, source((5, "e", "n")), strategy("historic"))
    format(e) shouldBe allNew(1, 2, 3, 5)
    marker(e) shouldBe Some("x1")
  }

  test("historic leaves closed versions as they are and never stops on them") {
    val e = entity("historic")
    writeOld(e, source(three: _*), ansiMode = false)
    deltaTable(e).update(lit(true), Map(p("IsCurrent") -> lit(false)))
    writeOld(e, source(three: _*), ansiMode = false)
    compact(e)
    def closed =
      read(e).where(!col(p("IsCurrent"))).collect().map(_.toString).sorted.toSeq
    val before = closed

    changedBy(e, source(changedSecond: _*)) shouldBe Seq(2)
    before.foreach(row => closed should contain(row))
    releasedRows(e) shouldBe 3
    // The closed versions share files with the rows of this merge.
    changedBy(e, source(three: _*)) shouldBe Seq(2)
    releasedRows(e) shouldBe 3
    operations(e, "UPDATE") shouldBe 2 // the one above that closed the rows, and the conversion
  }

  test("historic applies a change in the load that converts") {
    val e = entity("historic")
    writeOld(e, source(three: _*), ansiMode = false)

    changedBy(e, source(changedSecond: _*)) shouldBe Seq(2)
    format(e) shouldBe allNew(1, 2, 3)
    read(e).count() shouldBe 4
    releasedRows(e) shouldBe 0
  }

  test("historic converts a row without a hash") {
    val e = entity("historic")
    writeOld(e, source(three: _*), ansiMode = false)
    setHash(e, 2, null)

    changedBy(e, source(three: _*)) shouldBe empty
    format(e) shouldBe allNew(1, 2, 3)
  }

  test("historic counts a row without a hash in a marked table as changed") {
    val e = entity("historic")
    process(e, source(three: _*), strategy("historic"))
    setHash(e, 2, null)
    val updates = operations(e, "UPDATE")

    changedBy(e, source(three: _*)) shouldBe Seq(2)
    operations(e, "UPDATE") shouldBe updates
  }

  test("historic repairs old hashes that the slice hits in a marked table") {
    val e = entity("historic")
    process(e, source(three: _*), strategy("historic"))
    marker(e) shouldBe Some("x1")
    // An earlier version writes a row and a new one.
    setHash(e, 1, releasedHash(e, source((1, "a", "n"))))
    writeOld(e, source((4, "d", "n")), ansiMode = true)
    val updates    = operations(e, "UPDATE")
    val properties = operations(e, "SET TBLPROPERTIES")
    properties shouldBe 1

    val all = source(changedSecond :+ ((4, "d", "n")): _*)
    changedBy(e, all) shouldBe Seq(2)
    // A commit of the property would fail other loads that are in flight.
    operations(e, "SET TBLPROPERTIES") shouldBe properties
    format(e) shouldBe allNew(1, 2, 3, 4)
    operations(e, "UPDATE") shouldBe updates + 1
    read(e).count() shouldBe 5
  }

  test("historic leaves an old hash that the slice does not hit in a marked table") {
    val e = entity("historic")
    process(e, source(three: _*), strategy("historic"))
    setHash(e, 3, "a" * 64)
    compact(e)
    val updates = operations(e, "UPDATE")

    // Row 1 shares a file with row 3.
    changedBy(e, source((1, "A", "n"))) shouldBe Seq(1)
    hashes(e)(3) shouldBe "a" * 64
    operations(e, "UPDATE") shouldBe updates
  }

  test("historic repairs with ANSI off, deletion vectors and change data feed") {
    val defaults = "spark.databricks.delta.properties.defaults"
    val settings = Seq(
      (ansi, false, None),
      (s"$defaults.enableDeletionVectors", true, Some("delta.enableDeletionVectors")),
      (s"$defaults.enableChangeDataFeed", true, Some("delta.enableChangeDataFeed"))
    )
    for ((key, value, property) <- settings) withClue(s"$key: ") {
      withConf(key, value) {
        val e = entity("historic")
        process(e, source(three: _*), strategy("historic"))
        property.foreach { p =>
          val properties = deltaTable(e).detail().select("properties").head()
          properties.getMap[String, String](0).get(p) shouldBe Some("true")
        }
        setHash(e, 1, releasedHash(e, source((1, "a", "n"))))
        compact(e)
        val updates    = operations(e, "UPDATE")
        val properties = operations(e, "SET TBLPROPERTIES")

        changedBy(e, source(changedSecond: _*), value || key != ansi) shouldBe Seq(2)
        format(e) shouldBe allNew(1, 2, 3)
        read(e).count() shouldBe 4
        operations(e, "UPDATE") shouldBe updates + 1
        operations(e, "SET TBLPROPERTIES") shouldBe properties
      }
    }
  }

  test("a repeated stop is an error, other errors pass as they are") {
    val e = entity("historic")
    process(e, source(three: _*), strategy("historic"))
    val processing = new Processing(e, "unused")
    implicit val session: SparkSession = spark
    def stop =
      new RuntimeException("job", new RuntimeException("DATALAKE_UNCONVERTED_SOURCEHASH: a"))

    var attempts = 0
    HashMigration.convertingOnStop(processing) { () =>
      attempts += 1
      if (attempts == 1) throw stop
      attempts
    } shouldBe 2

    attempts = 0
    intercept[SourceHashException](
      HashMigration.convertingOnStop(processing) { () => attempts += 1; throw stop }
    )
    attempts shouldBe 2

    attempts = 0
    val other = new IllegalStateException("other")
    intercept[IllegalStateException](
      HashMigration.convertingOnStop(processing) { () => attempts += 1; throw other }
    ) shouldBe other
    attempts shouldBe 1
  }

  for (table <- Seq(false, true)) {
    val where = if (table) "table" else "path"

    test(
      s"historic on a $where refuses an unknown format before it reads the slice",
      RepeatedVariant.when(!table): _*
    ) {
      val e = entity("historic", table)
      writeOld(e, source(three: _*), ansiMode = false)
      setMarker(e, "x2")
      val written = version(e)

      // Duplicate keys would be the error once the slice is read.
      val error = intercept[SourceHashException](
        process(e, source((1, "a", "n"), (1, "b", "n")), strategy("historic"))
      )
      error.getMessage should include("x2")
      version(e) shouldBe written
    }

    test(
      s"historic on a $where loads a delivered hash whatever the marker says",
      RepeatedVariant.when(!table): _*
    ) {
      val e = entity("historic", table)
      def hashed(name: String, hash: String) =
        source((1, name, "n")).withColumn(p("SourceHash"), lit(hash))
      process(e, hashed("a", "first"), strategy("historic"))
      marker(e) shouldBe None
      // Without a marker, a delivered hash is still not converted.
      changedBy(e, hashed("ignored", "first")) shouldBe empty
      hashes(e) shouldBe Map(1 -> "first")
      marker(e) shouldBe None
      setMarker(e, "x2")

      changedBy(e, hashed("b", "second")) shouldBe Seq(1)
      marker(e) shouldBe Some("x2")
      operations(e, "UPDATE") shouldBe 0
    }

    test(
      s"historic on a $where sets a lost marker again without rewriting",
      RepeatedVariant.when(!table): _*
    ) {
      val e = entity("historic", table)
      process(e, source(three: _*), strategy("historic"))
      dropMarker(e)
      marker(e) shouldBe None

      changedBy(e, source(three: _*)) shouldBe empty
      marker(e) shouldBe Some("x1")
      operations(e, "UPDATE") shouldBe 0
    }

    test(
      s"historic on a $where goes on when the marker cannot be set",
      RepeatedVariant.when(!table): _*
    ) {
      val e = entity("historic", table)
      writeOld(e, source(three: _*), ansiMode = false)

      // Also what a crash between the conversion and the marker leaves behind.
      withoutProperties(changedBy(e, source(three: _*)) shouldBe empty)
      marker(e) shouldBe None
      format(e) shouldBe allNew(1, 2, 3)

      changedBy(e, source(three: _*)) shouldBe empty
      marker(e) shouldBe Some("x1")
      operations(e, "UPDATE") shouldBe 1
    }

    test(
      s"the first run on a $where marks the table only for Historic",
      RepeatedVariant.when(!table): _*
    ) {
      for ((processtype, expected) <- Seq("historic" -> Some("x1"), "merge" -> None)) {
        val e = entity(processtype, table)
        process(e, source(three: _*), strategy(processtype))
        marker(e) shouldBe expected
      }
      val full = entity("historic", table)
      process(full, source(three: _*), Full)
      marker(full) shouldBe None

      val empty = entity("historic", table)
      process(empty, source(three: _*).limit(0), strategy("historic"))
      marker(empty) shouldBe None
    }
  }

  test("the marker can be set on a path and on table names that need quoting") {
    val frame = spark.range(1).toDF("id")
    val path  = s"$testBasePath/quo ted`path"
    frame.write.format("delta").save(path)
    spark.sql("CREATE DATABASE IF NOT EXISTS migration_db")
    val table = s"marked_$randomPrefix"
    frame.write.format("delta").saveAsTable(s"migration_db.$table")

    val destinations = Seq(
      PathLocation(path),
      TableLocation(s"spark_catalog.migration_db.$table"),
      TableLocation(s"`migration_db`.`$table`")
    )
    for (destination <- destinations) withClue(s"$destination: ") {
      HashMigration.mark(destination)(spark)
      HashMigration.marker(destination)(spark) shouldBe Some("x1")
    }
  }

  test("reading the marker starts no job") {
    for (table <- Seq(false, true)) {
      val e = entity("historic", table)
      process(e, source(three: _*), strategy("historic"))
      // As a load does, open the table first.
      deltaTable(e).toDF.schema

      jobsStarted(marker(e) shouldBe Some("x1")) shouldBe 0
    }
  }

  test("historic neither converts nor marks on an empty slice") {
    val e = entity("historic")
    writeOld(e, source(three: _*), ansiMode = false)
    val before = rows(e)

    process(e, source(three: _*).limit(0), strategy("historic"))
    rows(e) shouldBe before
    marker(e) shouldBe None
  }

  test("historic converts a table when the source stops delivering the hash") {
    val e = entity("historic")
    val delivered = source(three: _*).withColumn(p("SourceHash"), lit("given"))
    process(e, delivered, strategy("historic"))
    marker(e) shouldBe None

    changedBy(e, source(three: _*)) shouldBe empty
    format(e) shouldBe allNew(1, 2, 3)
    marker(e) shouldBe Some("x1")

    // The source delivers again and stops again, the marker is still there.
    changedBy(e, delivered) shouldBe Seq(1, 2, 3)
    changedBy(e, source(three: _*)) shouldBe empty
    format(e) shouldBe allNew(1, 2, 3)
  }

  test("historic infers deletes on an old table without extra versions") {
    val e = entity("historic", inferDeletes = true)
    writeOld(e, source(three: _*), ansiMode = false)
    implicit val env: Environment = e.Environment
    new WatermarkData(e.Id).WriteWatermark(Seq((e.Watermark.head, 1L)))

    // Row 4 brings the partition of the missing row 2 into the slice.
    process(e, source((1, "a", "n"), (3, "c", "n"), (4, "d", "n")), strategy("historic"))
    read(e).count() shouldBe 4
    read(e).where(col(p("deleted"))).select("ID").collect().map(_.getInt(0)) shouldBe Array(2)
    format(e) shouldBe allNew(1, 3, 4)
  }

  for (processtype <- Seq("merge", "historic")) {

    test(s"$processtype restores a deleted row that an earlier version stored") {
      val e = entity(processtype)
      writeOld(e, source(three: _*).withColumn(p("deleted"), col("ID") === 2), ansiMode = false)

      process(e, source(three: _*), strategy(processtype))
      deletedIds(e) shouldBe empty
      format(e) shouldBe allNew(1, 2, 3)
    }

    // Merge leaves the old hash on a row it marks as deleted, and only that brings the row back:
    // with a current hash it would count as unchanged. Historic writes a new version either way.
    test(s"$processtype brings back a row that was deleted on an old table") {
      val e = entity(processtype)
      writeOld(e, source(three: _*), ansiMode = false)

      process(e, source(three: _*).withColumn(p("deleted"), col("ID") === 2), strategy(processtype))
      deletedIds(e) shouldBe Seq(2)
      format(e)(2) shouldBe (if (processtype == "merge") "old" else "new")
      process(e, source(three: _*), strategy(processtype))
      deletedIds(e) shouldBe empty
      format(e) shouldBe allNew(1, 2, 3)
    }

    test(s"$processtype finds a value that moved between columns on an old row") {
      val e = entity(processtype)
      writeOld(e, source((1, "ab", "c"), (2, "x", null), (3, "c", "n")), ansiMode = true)
      val moved = source((1, "a", "bc"), (2, null, "x"), (3, "c", "n"))

      process(e, moved, strategy(processtype))
      read(e).where(col("full_name") === "a" && col("note") === "bc").count() shouldBe 1
      read(e).where(col("full_name").isNull && col("note") === "x").count() shouldBe 1
      changedBy(e, moved) shouldBe empty
    }

    test(s"$processtype converts a table without a deleted column") {
      val e = entity(processtype)
      writeOld(e, source(three: _*), ansiMode = false)
      val path = e.getOutput.silver.asInstanceOf[PathLocation].path
      read(e)
        .drop(p("deleted"))
        .localCheckpoint()
        .write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("Region")
        .save(path)

      withConf(autoMerge, true) {
        process(e, source(three: _*), strategy(processtype))
        format(e) shouldBe allNew(1, 2, 3)
        changedBy(e, source(three: _*)) shouldBe empty
      }
    }

    test(s"$processtype keeps and compares a hash that the source delivers") {
      val e = entity(processtype)
      def hashed(name: String, hash: String) =
        source((1, name, "n")).withColumn(p("SourceHash"), lit(hash))

      // A source can use any value, also one that looks like a format of the library.
      for (first <- Seq("a" * 64, "x2:given")) {
        process(e, hashed("a", first), strategy(processtype))
        hashes(e) shouldBe Map(1 -> first)
        changedBy(e, hashed("ignored", first)) shouldBe empty
        hashes(e) shouldBe Map(1 -> first)
      }
      changedBy(e, hashed("b", "second")) shouldBe Seq(1)
      hashes(e) shouldBe Map(1 -> "second")
    }
  }

  test("merge writes a row with an empty stored hash once") {
    val e = entity("merge")
    process(e, source(three: _*), strategy("merge"))
    setHash(e, 2, null)

    changedBy(e, source(three: _*)) shouldBe Seq(2)
    format(e) shouldBe allNew(1, 2, 3)
    changedBy(e, source(three: _*)) shouldBe empty
  }

  test("historic counts rows once when a column is missing from the slice") {
    val e = entity("historic")
    writeOld(e, source((1, "a", "n"), (3, "c", null)), ansiMode = false)
    val without = source((1, "a", "n"), (3, "c", null)).drop("note")

    withConf(autoMerge, true) {
      // Row 3 holds no value there.
      changedBy(e, without) shouldBe Seq(1)
      changedBy(e, without) shouldBe empty
    }
  }

  test("historic converts nested values with small decimals without changes") {
    val values = Seq(
      "named_struct('d', CAST(0 AS DECIMAL(38,18)))",
      "array(CAST(0 AS DECIMAL(10,7)))",
      "map('k', CAST(-0.0000001 AS DECIMAL(38,18)))",
      "named_struct('t', TIMESTAMP'2024-01-02 03:04:05.123456', 'n', CAST(NULL AS INT))"
    )
    for (written <- Seq(true, false); run <- Seq(true, false)) {
      val e = entity("historic")
      val df = values.zipWithIndex.foldLeft(source((1, "a", "n"))) { case (frame, (value, i)) =>
        frame.withColumn(s"nested$i", expr(value))
      }
      writeOld(e, df, ansiMode = written)

      withClue(s"written with ANSI $written, run with $run: ") {
        changedBy(e, df, run) shouldBe empty
        format(e) shouldBe allNew(1)
      }
    }
  }

  test("historic converts a table with casts and renames without changes") {
      val columns = """
        { "name": "ID", "fieldroles": ["businesskey"] },
        { "name": "name", "newname": "full name" },
        { "name": "qty", "datatype": "integer" },
        { "name": "amount", "datatype": "decimal(18,2)" },
        { "name": "day", "datatype": "date" },
        { "name": "at", "datatype": "timestamp" },
        { "name": "", "newname": "label", "expression": "concat(name, '-', qty)" }"""
      def df(qty: String) = spark.sql(
        s"SELECT 1 AS ID, 1L AS SeqNr, 'a' AS name, '$qty' AS qty, " +
          "CAST(1.005 AS DECIMAL(38,18)) AS amount, '2024-01-02' AS day, " +
          "'2024-01-02 03:04:05.123456' AS at"
      )
      val e = entity("historic", columns = columns)
      writeOld(e, df("007").withColumn("Region", lit("odd")), ansiMode = false)

      changedBy(e, df("007").withColumn("Region", lit("odd"))) shouldBe empty
      format(e) shouldBe allNew(1)
      changedBy(e, df("008").withColumn("Region", lit("odd"))) shouldBe Seq(1)
    }

  test("historic compares a struct of a converted table by field name") {
    val e = entity("historic")
    def df(value: String) = source((1, "a", "n")).withColumn("st", expr(value))
    writeOld(e, df("named_struct('x', 1, 'y', 2)"), ansiMode = true)

    changedBy(e, df("named_struct('y', 2, 'x', 1)")) shouldBe empty
    changedBy(e, df("named_struct('y', 3, 'x', 1)")) shouldBe Seq(1)
  }

  private def typed(big: String, dec: String, num: String, at: String): DataFrame =
    spark.sql(
      s"SELECT 1 AS ID, 1L AS SeqNr, 'odd' AS Region, $big AS big, $dec AS dec, $num AS num, " +
        s"$at AS at"
    )

  private val silverTyped =
    typed("7L", "CAST(1.5 AS DECIMAL(38,18))", "5", "TIMESTAMP'2024-01-02 03:04:05'")

  private val otherTypes = Seq(
    "int for bigint" -> typed("7", "CAST(1.5 AS DECIMAL(38,18))", "5",
      "TIMESTAMP'2024-01-02 03:04:05'"),
    "a narrower decimal" -> typed("7L", "CAST(1.5 AS DECIMAL(18,2))", "5",
      "TIMESTAMP'2024-01-02 03:04:05'"),
    "text for a number" -> typed("7L", "CAST(1.5 AS DECIMAL(38,18))", "'005'",
      "TIMESTAMP'2024-01-02 03:04:05'"),
    "a timestamp without time zone" -> typed("7L", "CAST(1.5 AS DECIMAL(38,18))", "5",
      "TIMESTAMP_NTZ'2024-01-02 03:04:05'")
  )

  for ((label, df) <- otherTypes; evolve <- Seq(true, false)) {
    test(
      s"merge sees no change in $label, autoMerge $evolve",
      RepeatedVariant.when(evolve && label != "int for bigint"): _*
    ) {
      val e = entity("merge")
      process(e, silverTyped, strategy("merge"))

      withConf(autoMerge, evolve) {
        changedBy(e, df) shouldBe empty
        format(e) shouldBe allNew(1)
      }
    }
  }

  test("merge fails on a value that the column cannot hold and writes nothing") {
    val cases = Seq(
      ("CAST(NULL AS INT)", "'abc'", "CAST_INVALID_INPUT"),
      ("5", "'abc'", "CAST_INVALID_INPUT"),
      ("CAST(NULL AS INT)", "3000000000L", "DELTA_CAST_OVERFLOW_IN_TABLE_WRITE")
    )
    for ((stored, value, expected) <- cases; mode <- Seq(true, false)) {
      val e = entity("merge")
      def df(num: String) =
        typed("7L", "CAST(1.5 AS DECIMAL(38,18))", num, "TIMESTAMP'2024-01-02 03:04:05'")
      withConf(ansi, mode)(process(e, df(stored), strategy("merge")))
      val written = version(e)

      withClue(s"$value on $stored, ansi $mode: ") {
        val error = intercept[Exception](
          withConf(ansi, mode)(process(e, df(value), strategy("merge")))
        )
        messages(error) should include(expected)
        version(e) shouldBe written
      }
    }
  }

  test("merge fails on a text that is longer than its column") {
    val e = entity("merge", table = true)
    val t = e.getOutput.silver.asInstanceOf[TableLocation].table
    def df(c: String) = spark.sql(s"SELECT 1 AS ID, 1L AS SeqNr, 'odd' AS Region, '$c' AS c")
    writeOld(e, df("abcde"), ansiMode = true)
    // A released hash counts as changed, so compare with a converted row.
    val old = read(e)
    val columns = old.schema.fields
      .map(f => if (f.name == "c") "c CHAR(5)" else s"`${f.name}` ${f.dataType.sql}")
      .mkString(", ")
    val kept = spark.createDataFrame(java.util.Arrays.asList(old.collect(): _*), old.schema)
    spark.sql(s"CREATE OR REPLACE TABLE $t ($columns) USING delta PARTITIONED BY (Region)")
    kept.write.format("delta").mode("append").saveAsTable(t)

    process(e, df("abcde"), strategy("merge"))
    format(e) shouldBe allNew(1)
    // Padding to the length of the column cuts the text to the stored value.
    val converted = version(e)
    val error = intercept[Exception](process(e, df("abcdefg"), strategy("merge")))
    messages(error) should include("EXCEED_CHAR_VARCHAR_LIMIT")
    version(e) shouldBe converted
  }

  for (table <- Seq(false, true)) {
    val where = if (table) "table" else "path"

    test(
      s"full loads and first runs on a $where write the new hash only",
      RepeatedVariant.when(!table): _*
    ) {
      for (processtype <- Seq("merge", "historic")) {
        val first = entity(processtype, table)
        process(first, source((1, "a", "n")), strategy(processtype))
        format(first) shouldBe allNew(1)

        // Both partitions of the entity, so the full load replaces every row.
        val existing = entity(processtype, table)
        writeOld(existing, source(three: _*), ansiMode = false)
        val columns = read(existing).columns.toSeq
        process(existing, source(three: _*), Full)
        format(existing) shouldBe allNew(1, 2, 3)
        read(existing).columns.toSeq shouldBe columns
      }
    }

    test(
      s"a full load on a $where stores the hash in the types of the table",
      RepeatedVariant.when(!table): _*
    ) {
      val e = entity("merge", table)
      def df(value: String) = source((1, "a", "n")).withColumn("st", expr(value))
      writeOld(e, df("named_struct('x', 1, 'y', 2)"), ansiMode = true)

      // The table keeps its own order of the fields, the slice has another one.
      process(e, df("named_struct('y', 2, 'x', 1)"), Full)
      format(e) shouldBe allNew(1)
      changedBy(e, df("named_struct('x', 1, 'y', 2)")) shouldBe empty
    }
  }

  test("without a system prefix only the columns of the library stay out of the hash") {
    val columns = """{ "name": "ID", "fieldroles": ["businesskey"] }"""
    // Outside the silver folder that other suites read the prefix from.
    val e = entity("merge", columns = columns, prefix = "", root = "/noprefix")
    def df(current: Boolean, from: String) = spark.sql(
      s"SELECT 1 AS ID, 1L AS SeqNr, $current AS IsCurrent, '$from' AS ValidFrom"
    )
    process(e, df(current = true, "2024"), strategy("merge"))
    read(e).columns should contain allOf ("SourceHash", "deleted", "lastSeen")

    def stored = read(e).select("IsCurrent", "ValidFrom").head().toString
    process(e, df(current = false, "2024"), strategy("merge"))
    stored shouldBe "[false,2024]"
    process(e, df(current = false, "2025"), strategy("merge"))
    stored shouldBe "[false,2025]"
  }
}
