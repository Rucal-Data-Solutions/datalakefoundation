package datalake.processing

import java.util.concurrent.{ Callable, CountDownLatch, CyclicBarrier, Executors, TimeUnit }
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters._

import io.delta.tables.DeltaTable
import org.apache.spark.scheduler.{
  SparkListener,
  SparkListenerJobEnd,
  SparkListenerJobStart,
  SparkListenerTaskEnd
}
import org.apache.spark.sql.{ DataFrame, Row, SparkSession }
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.StreamingQuery
import org.scalatest.funsuite.AnyFunSuite
import datalake.core.RepeatedKeyException
import datalake.metadata._

/** Merge finds a key whose row is stored in a partition that the slice does not have. */
class MergeMovedKeysSpec extends AnyFunSuite with SparkSessionTest with SummaryCapture {

  private var nextId = 9300

  private case class Rec(
      id: Int,
      name: String,
      region: String = "north",
      deleted: Boolean = false,
      seq: Long = 100L
  )

  private def delete(id: Int, region: String = null): Rec =
    Rec(id, null, region, deleted = true)

  private def p(column: String): String = s"$randomPrefix$column"

  private def entity(
      deletes: Boolean = false,
      partitions: Seq[String] = Seq("Region"),
      partitionInKey: Boolean = false,
      table: Boolean = false,
      processType: String = "merge",
      destination: Option[String] = None
  ): Entity = {
    nextId += 1
    val roles = if (partitionInKey) """"businesskey", "partition"""" else """"partition""""
    val columns = partitions.map(c => s"""{ "name": "$c", "fieldroles": [$roles] }""")
    val silver =
      if (table) {
        spark.sql("CREATE DATABASE IF NOT EXISTS moved_keys_db")
        s""", "silver_table": "moved_keys_db.t_${nextId}_$randomPrefix""""
      } else ""
    val target   = destination.fold("")(d => s""", "destination": "$d\"""")
    val settings = new StringMetadataSettings()
    settings.initialize(s"""
    {
      "environment": {
        "name": "MOVEDKEYS", "timezone": "Europe/Amsterdam",
        "root_folder": "${testBasePath.replace("\\", "/")}",
        "raw_path": "/$${connection}/$${entity}", "bronze_path": "/$${connection}/$${entity}",
        "silver_path": "/$${connection}/$${destination}",
        "systemfield_prefix": "$randomPrefix", "output_method": "paths"
      },
      "connections": [{ "name": "test_connection", "enabled": true, "settings": {} }],
      "entities": [{
        "id": $nextId, "name": "moved_keys_$nextId", "enabled": true,
        "connection": "test_connection", "processtype": "$processType"$target,
        "watermark": [ { "column_name": "SeqNr", "operation": "or", "operation_group": 0,
            "expression": "'$${last_value}'" } ],
        "columns": [ { "name": "ID", "fieldroles": ["businesskey"] }, ${columns.mkString(",")} ],
        "settings": { "delete_missing": $deletes $silver }, "transformations": []
      }]
    }""")
    new Metadata(settings, override_env).getEntity(nextId)
  }

  private def sqlName(e: Entity): String = e.getOutput.silver match {
    case PathLocation(path)  => s"delta.`$path`"
    case TableLocation(name) => name
  }

  private def read(e: Entity): DataFrame = spark.read.table(sqlName(e))

  private def append(e: Entity, rows: DataFrame): Unit = {
    val writer = rows.write.format("delta").mode("append")
    e.getOutput.silver match {
      case PathLocation(path)  => writer.save(path)
      case TableLocation(name) => writer.saveAsTable(name)
    }
  }

  private def merge(
      broadcastRows: Long,
      collectedKeys: Long = MovedKeys.CollectedKeys,
      warnedMoves: Long = MovedKeys.WarnedMoves
  ): ProcessStrategy =
    new ProcessStrategy {
      override val Name: String = "limitedmerge"

      def Process(
          processing: Processing
      )(implicit spark: SparkSession): Option[StreamingQuery] =
        Merge.run(processing, broadcastRows, collectedKeys, warnedMoves)
    }

  private def loadDf(
      e: Entity,
      df: DataFrame,
      time: Option[String] = None,
      strategy: Option[ProcessStrategy] = None
  ): Unit = {
    // Distinct processing times.
    Thread.sleep(5)
    val name = s"slice_${e.Id}_${System.nanoTime()}.parquet"
    df.write.parquet(s"${e.getPaths.bronzepath}/$name")
    new Processing(e, name, time.map("processing.time" -> _).toMap)
      .Process(strategy.getOrElse(Merge))
    ()
  }

  private def frame(records: Seq[Rec]): DataFrame = {
    import spark.implicits._
    records
      .map(r => (r.id, r.seq, r.region, r.name, r.deleted))
      .toDF("ID", "SeqNr", "Region", "name", p("deleted"))
  }

  private def load(e: Entity, records: Rec*): Unit = loadDf(e, frame(records))

  private def reported(e: Entity, records: Rec*): Seq[Map[String, Long]] =
    summaries(Merge)(load(e, records: _*))

  /** The same, with the keys looked up on the path for more than `collectedKeys` unknown keys. */
  private def reportedWith(collectedKeys: Long)(
      e: Entity,
      records: Rec*
  ): Seq[Map[String, Long]] = {
    val strategy = merge(HistoricClassification.BroadcastKeys, collectedKeys)
    summaries(Merge)(loadDf(e, frame(records), strategy = Some(strategy)))
  }

  // 0 looks up every slice with unknown keys as one with too many to collect.
  private val lookups = Seq(0L, MovedKeys.CollectedKeys)

  /** All rows as (id, name, region, deleted), duplicates included. */
  private def rows(e: Entity): Seq[(Int, String, String, Boolean)] =
    read(e)
      .select(col("ID"), col("name"), col("Region").cast("string"), col(p("deleted")))
      .collect()
      .map(r => (r.getInt(0), r.getString(1), r.getString(2), r.getBoolean(3)))
      .toSeq
      .sortBy(x => (x._1, String.valueOf(x._3)))

  private def live(records: Rec*) =
    records
      .map(r => (r.id, r.name, r.region, r.deleted))
      .sortBy(x => (x._1, String.valueOf(x._3)))

  private def row(e: Entity, id: Int): Row = read(e).where(col("ID") === id).head()

  private def removeDataFiles(e: Entity, region: String): Unit = {
    val files = read(e)
      .where(col("Region") === region)
      .select(input_file_name())
      .distinct()
      .collect()
    files should not be empty
    files.foreach(r => new java.io.File(new java.net.URI(r.getString(0))).delete() shouldBe true)
    // The trap works: reading everything hits the removed file.
    an[Exception] should be thrownBy read(e).collect()
    ()
  }

  private val three = Seq(Rec(1, "a"), Rec(2, "b"), Rec(3, "c", "south"))

  for {
    table <- Seq(false, true)
    dv    <- Seq(false, true)
  } {
    val what = s"${if (table) "table" else "path"}, deletion vectors $dv"

    test(s"a moved key stays one row, $what", RepeatedVariant.when(table != dv): _*) {
      val e = entity(table = table)
      load(e, three: _*)
      spark.sql(
        s"ALTER TABLE ${sqlName(e)} SET TBLPROPERTIES ('delta.enableDeletionVectors' = $dv)"
      )
      val moved = Rec(1, "A", "south")
      reported(e, moved) shouldBe Seq(metrics(records = 1, updated = 1))
      rows(e) shouldBe live(moved, Rec(2, "b"), Rec(3, "c", "south"))
      reported(e, moved) shouldBe Seq(metrics(records = 1, unchanged = 1))
    }
  }

  for (collected <- lookups) {
    test(s"a key moves to a new partition, into and out of null, collected $collected") {
      val e = entity()
      load(e, three: _*)
      for (region <- Seq("west", null, "north")) {
        reportedWith(collected)(e, Rec(1, "a", region)) shouldBe
          Seq(metrics(records = 1, updated = 1))
        rows(e) shouldBe live(Rec(1, "a", region), Rec(2, "b"), Rec(3, "c", "south"))
      }
    }
  }

  test("a key moves with two partition columns") {
    import spark.implicits._
    val e = entity(partitions = Seq("Region", "Country"))
    def run(records: (Int, String, String, String)*) = summaries(Merge)(
      loadDf(e, records.toDF("ID", "name", "Region", "Country").withColumn("SeqNr", lit(100L)))
    )
    run((1, "a", "north", "nl"), (2, "b", "north", "be"), (3, "c", "south", null))

    run((1, "a", "south", "be"), (3, "c", "north", "nl")) shouldBe
      Seq(metrics(records = 2, updated = 2))

    read(e)
      .select("ID", "Region", "Country")
      .collect()
      .map(r => (r.getInt(0), r.getString(1), r.getString(2)))
      .sortBy(_._1) shouldBe
      Array((1, "south", "be"), (2, "north", "be"), (3, "north", "nl"))
  }

  for {
    (dataType, first, second) <- Seq(("int", "1", "2"), ("date", "2024-01-05", "2024-02-06"))
  } {
    test(s"a key moves between $dataType partitions, with text in the slice") {
      val e = entity()
      loadDf(
        e,
        frame(Seq(Rec(1, "a", first), Rec(2, "b", first)))
          .withColumn("Region", col("Region").cast(dataType))
      )
      reported(e, Rec(1, "a", second)) shouldBe Seq(metrics(records = 1, updated = 1))
      rows(e) shouldBe live(Rec(1, "a", second), Rec(2, "b", first))
    }
  }

  test("a key moves with a special character in the partition column") {
    val e = entity(partitions = Seq("Region#1"))
    def run(records: Rec*) = loadDf(e, frame(records).withColumnRenamed("Region", "Region#1"))
    run(three: _*)
    run(Rec(1, "a", "south"))

    read(e)
      .select("ID", "Region#1")
      .collect()
      .map(r => (r.getInt(0), r.getString(1)))
      .sortBy(_._1) shouldBe Array((1, "south"), (2, "north"), (3, "south"))
  }

  for (deletes <- Seq(true, false)) {
    test(s"the old partition of a moved key is no part of the delete scope, $deletes") {
      val e = entity(deletes)
      load(e, three :+ Rec(4, "d", "south"): _*)
      // Row 4 is missing from a partition of the slice, row 2 is in the old one.
      val moved = Rec(1, "a", "south", seq = 200L)
      reported(e, moved, Rec(3, "c", "south")) shouldBe
        Seq(metrics(records = 2, updated = 1, unchanged = 1))

      rows(e) shouldBe
        live(moved, Rec(2, "b"), Rec(3, "c", "south"), Rec(4, "d", "south", deletes))
    }
  }

  for (collected <- lookups) {
    test(s"a key-only delete only marks a row in another partition, collected $collected") {
      val e = entity()
      load(e, three: _*)
      val before = row(e, 1)

      reportedWith(collected)(e, delete(1), delete(9)) shouldBe
        Seq(metrics(records = 2, deleted = 2))

      rows(e) shouldBe
        live(Rec(1, "a", "north", deleted = true), Rec(2, "b"), Rec(3, "c", "south"))
      val after = row(e, 1)
      after.getAs[String](p("SourceHash")) shouldBe before.getAs[String](p("SourceHash"))
      after.getAs[String]("Region") shouldBe "north"

      // A second time nothing is written, and the row can come back elsewhere.
      reportedWith(collected)(e, delete(1)) shouldBe Seq(metrics(records = 1, deleted = 1))
      row(e, 1) shouldBe after
      reportedWith(collected)(e, Rec(1, "a", "south")) shouldBe
        Seq(metrics(records = 1, updated = 1))
      rows(e) shouldBe live(Rec(1, "a", "south"), Rec(2, "b"), Rec(3, "c", "south"))
    }
  }

  private def keyed(e: Entity, records: (String, Int, String, String)*): DataFrame = {
    import spark.implicits._
    records
      .toDF(s"PK_${e.Destination}", "ID", "name", "Region")
      .withColumn("SeqNr", lit(100L))
  }

  for (partitionInKey <- Seq(false, true)) {
    test(s"a delivered key is found elsewhere, partition in the business key $partitionInKey") {
      val e = entity(partitionInKey = partitionInKey)
      loadDf(e, keyed(e, ("k1", 1, "a", "north"), ("k2", 2, "b", "north")))
      loadDf(e, keyed(e, ("k1", 1, "a", "south")))
      rows(e) shouldBe Seq((1, "a", "south", false), (2, "b", "north", false))
    }
  }

  test("a delivered hash that stays equal still moves the row") {
    val e = entity()
    def run(records: (String, Int, String, String)*) =
      summaries(Merge)(loadDf(e, keyed(e, records: _*).withColumn(p("SourceHash"), col("name"))))
    run(("k1", 1, "a", "north"), ("k2", 2, "b", "south"))

    run(("k1", 1, "a", "south")) shouldBe Seq(metrics(records = 1, updated = 1))
    rows(e) shouldBe Seq((1, "a", "south", false), (2, "b", "south", false))
    run(("k1", 1, "a", "south")) shouldBe Seq(metrics(records = 1, unchanged = 1))
    for (region <- Seq(null, "south")) {
      run(("k1", 1, "a", region)) shouldBe Seq(metrics(records = 1, updated = 1))
      rows(e) shouldBe Seq((1, "a", region, false), (2, "b", "south", false))
    }
  }

  for (limit <- Seq(0L, HistoricClassification.BroadcastKeys)) {
    test(
      s"a computed key with the partition in the key is not looked up elsewhere, $limit",
      RepeatedVariant.when(limit == 0L): _*
    ) {
      val e = entity(partitionInKey = true)
      load(e, three: _*)
      removeDataFiles(e, "north")

      loadDf(e, frame(Seq(Rec(1, "a", "south"))), strategy = Some(merge(limit)))

      read(e).where(col("Region") === "south").count() shouldBe 2
    }

    for (adaptive <- Seq(true, false))
      test(
        s"nothing outside the slice is read when its keys are all there, $limit, AQE $adaptive",
        RepeatedVariant.when(limit == 0L && adaptive): _*
      ) {
        // With delete_missing Delta reads the whole table in the merge itself.
        val e = entity()
        load(e, three: _*)
        removeDataFiles(e, "north")

        spark.conf.set("spark.sql.adaptive.enabled", adaptive.toString)
        try
          loadDf(e, frame(Seq(Rec(3, "C", "south", seq = 200L))), strategy = Some(merge(limit)))
        finally spark.conf.unset("spark.sql.adaptive.enabled")

        read(e).where(col("Region") === "south").select("name").head().getString(0) shouldBe "C"
      }
  }

  for {
    // With 1 a slice of two keys is over the limit and its one unknown key is not.
    limit    <- Seq(1L, HistoricClassification.BroadcastKeys)
    adaptive <- Seq(true, false)
  } test(
    s"a new key is added and a moved key moves, broadcast limit $limit, AQE $adaptive",
    RepeatedVariant.when((limit == 1L) == adaptive): _*
  ) {
    val e = entity()
    load(e, three: _*)
    val stays = Rec(3, "c", "south")
    def run(records: Rec*) =
      summaries(Merge)(loadDf(e, frame(records), strategy = Some(merge(limit))))

    spark.conf.set("spark.sql.adaptive.enabled", adaptive.toString)
    try {
      run(stays, Rec(9, "i", "south")) shouldBe
        Seq(metrics(records = 2, inserted = 1, unchanged = 1))
      run(stays, Rec(1, "a", "south")) shouldBe
        Seq(metrics(records = 2, updated = 1, unchanged = 1))
    } finally spark.conf.unset("spark.sql.adaptive.enabled")

    rows(e) shouldBe live(Rec(1, "a", "south"), Rec(2, "b"), stays, Rec(9, "i", "south"))
  }

  // Row 1 has a copy in "north", as a load without the lookup leaves it.
  private def withCopy(e: Entity): Unit = {
    load(e, three :+ Rec(4, "d"): _*)
    append(
      e,
      read(e).where(col("ID") === 1).withColumn("Region", lit("south")).localCheckpoint()
    )
  }

  test("a key with a row in the slice keeps its copy elsewhere") {
    val e = entity()
    withCopy(e)

    reported(e, Rec(1, "A", "south")) shouldBe Seq(metrics(records = 1, updated = 1))

    rows(e) shouldBe
      live(Rec(1, "a"), Rec(1, "A", "south"), Rec(2, "b"), Rec(3, "c", "south"), Rec(4, "d"))
  }

  for {
    deletes   <- Seq(false, true)
    collected <- lookups
  } {
    val what = s"delete_missing $deletes, collected $collected"

    test(
      s"a copy stays when another key moves out of its partition, $what",
      RepeatedVariant.when(deletes == (collected == 0L)): _*
    ) {
      val e = entity(deletes)
      withCopy(e)

      val slice = Seq(Rec(1, "A", "south", seq = 200L), Rec(4, "d", "south"), Rec(3, "c", "south"))
      reportedWith(collected)(e, slice: _*) shouldBe
        Seq(metrics(records = 3, updated = 2, unchanged = 1))

      rows(e) shouldBe live(
        Rec(1, "a"),
        Rec(1, "A", "south"),
        Rec(2, "b"),
        Rec(3, "c", "south"),
        Rec(4, "d", "south")
      )
    }
  }

  test("a copy that was marked before at the same time is not counted as restored") {
    val e    = entity()
    val time = "2025-05-05T12:00:00"
    withCopy(e)
    spark.sql(
      s"UPDATE ${sqlName(e)} SET `${p("deleted")}` = true, " +
        s"`${p("lastSeen")}` = to_timestamp('$time') WHERE ID = 1 AND Region = 'north'"
    )

    val slice = Seq(Rec(1, "A", "south"), Rec(4, "d", "south"), delete(3, "south"))
    summaries(Merge)(loadDf(e, frame(slice), Some(time))) shouldBe
      Seq(metrics(records = 3, updated = 2, deleted = 1))
  }

  private def version(e: Entity): Long = {
    val history = spark.sql(s"DESCRIBE HISTORY ${sqlName(e)}")
    history.agg(max("version")).head().getLong(0)
  }

  // What the message says when the search stopped before it had every row.
  private val atLeastOne = "At least one key"

  /** Expects the load to stop with `keys` in the message, without a commit. */
  private def stops(
      e: Entity,
      keys: String,
      limit: Long = HistoricClassification.BroadcastKeys,
      collectedKeys: Long = MovedKeys.CollectedKeys
  )(slice: DataFrame): Unit = {
    val before  = rows(e)
    val current = version(e)
    val error = intercept[RepeatedKeyException] {
      loadDf(e, slice, strategy = Some(merge(limit, collectedKeys)))
    }
    error.getMessage should include(keys)
    error.getMessage should include("Nothing was written")
    error.getMessage should include("\"businesskey\"")
    error.getMessage should include(e.getOutput.silver.toString)
    version(e) shouldBe current
    rows(e) shouldBe before
    ()
  }

  // Adds a row for key 1 as a load without the lookup leaves it.
  private def copy(e: Entity, region: String, deleted: Boolean = false): Unit =
    append(
      e,
      read(e)
        .where(col("ID") === 1 && col("Region") === "north")
        .limit(1)
        .withColumn("Region", lit(region))
        .withColumn(p("deleted"), lit(deleted))
        .localCheckpoint()
    )

  for {
    limit             <- Seq(0L, HistoricClassification.BroadcastKeys)
    (where, elsewhere) <- Seq("one partition" -> "north", "two partitions" -> "south")
  } {
    test(
      s"a key with two rows elsewhere in $where stops the load, broadcast limit $limit",
      RepeatedVariant.when((limit == 0L) == (elsewhere == "north")): _*
    ) {
      val e = entity()
      load(e, three: _*)
      copy(e, elsewhere)

      // Key 2 has one row elsewhere and would move, key 9 is new.
      stops(e, "1 key(s)", limit)(
        frame(Seq(Rec(1, "A", "west"), Rec(2, "B", "west"), Rec(9, "i", "west")))
      )
    }
  }

  test("only a delete of a key with several rows elsewhere stops the load, deleted rows count") {
    val e = entity()
    load(e, three: _*)
    copy(e, "south", deleted = true)

    stops(e, atLeastOne)(frame(Seq(delete(1))))
  }

  test("a delivered key that is twice in the slice does not count as a repeated row") {
    val e = entity()
    loadDf(e, keyed(e, ("k1", 1, "a", "north")))

    val error = intercept[Exception] {
      loadDf(e, keyed(e, ("k1", 1, "b", "south"), ("k1", 1, "c", "south")))
    }
    error should not be a[RepeatedKeyException]
  }

  // A row per key per day, the day outside the business key.
  private val days = Seq("2024-01-01", "2024-01-02", "2024-01-03")

  private def day(e: Entity, region: String): Unit = load(e, Rec(1, region, region))

  test("a table with a row per day stops when a new day comes in") {
    val e = entity()
    day(e, days.head)
    days.tail.foreach(d =>
      append(e, read(e).limit(1).withColumn("Region", lit(d)).localCheckpoint())
    )

    stops(e, atLeastOne)(frame(Seq(Rec(1, "new", "2024-01-04"))))
  }

  test("a slice without unknown keys reads nothing outside the slice") {
    val e = entity()
    load(e, three: _*)
    removeDataFiles(e, "north")

    load(e, Rec(3, "C", "south"))

    read(e).where(col("Region") === "south").count() shouldBe 1
  }

  test("a delivered key twice in the slice fails when its row is elsewhere") {
    val e = entity()
    loadDf(e, keyed(e, ("k1", 1, "a", "north")))
    val before = rows(e)

    an[Exception] should be thrownBy loadDf(
      e,
      keyed(e, ("k1", 1, "b", "south"), ("k1", 1, "c", "south"))
    )
    rows(e) shouldBe before
  }

  // With 8 the slice is over the limit and its keys without a row in "south" are not.
  for (limit <- Seq(1L, 8L, HistoricClassification.BroadcastKeys)) {
    test(
      s"counts of a mixed slice with a reused processing time, broadcast limit $limit",
      RepeatedVariant.when(limit == 1L): _*
    ) {
      val e    = entity(deletes = true)
      val time = Some("2025-05-05T12:00:00")
      // The slice has no row in "north".
      val eight =
        (1 to 8).map(i => Rec(i, s"v$i", if (Set(1, 2, 6)(i)) "south" else "north"))
      load(e, eight: _*)
      // Marked with the time that is used again.
      loadDf(e, frame(eight.take(6) ++ Seq(delete(7, "north"), delete(8, "north"))), time)

      val slice = Seq(
        Rec(1, "v1", "south"), // unchanged
        Rec(2, "w", "south"), // changed
        Rec(3, "v3", "south"), // moved
        Rec(4, "w", "south"), // moved and changed
        delete(5), // deleted elsewhere
        delete(7), // deleted already
        Rec(8, "v8", "south"), // restored and moved
        Rec(9, "v9", "south"), // new
        delete(10) // unknown
      )
      summaries(Merge)(loadDf(e, frame(slice), time, Some(merge(limit)))) shouldBe Seq(
        metrics(records = 9, inserted = 1, updated = 4, deleted = 3, unchanged = 1)
      )

      rows(e) shouldBe live(
        Rec(1, "v1", "south"),
        Rec(2, "w", "south"),
        Rec(3, "v3", "south"),
        Rec(4, "w", "south"),
        Rec(5, "v5", deleted = true),
        Rec(6, "v6", "south", deleted = true), // missing from a partition of the slice
        Rec(7, "v7", deleted = true),
        Rec(8, "v8", "south"),
        Rec(9, "v9", "south")
      )
    }
  }

  test("a table that has only partitions of the slice is not read for moved keys") {
    val e = entity()
    load(e, three: _*)
    val table = DeltaTable.forPath(spark, e.getOutput.silver.asInstanceOf[PathLocation].path)
    removeDataFiles(e, "north")
    import spark.implicits._
    val partitions = Seq(PartitionValues("Region", Seq("north", "south"), holdsNull = false))
    val key = s"PK_${e.Destination}"

    MovedKeys.find(
      Seq("unknown").toDF(key),
      1,
      table.toDF,
      key,
      partitions,
      PartitionCondition(partitions, table.toDF.schema).get,
      expr(s"source.$key = target.$key"),
      HistoricClassification.BroadcastKeys
    ) shouldBe None
  }

  /** The number of rows that the tasks of `body` read from files. */
  private def rowsRead(body: => Unit): Long = {
    val context = spark.sparkContext
    val read    = new AtomicLong(0)
    val last    = new CountDownLatch(1)
    val group   = s"rows_read_${System.nanoTime()}"
    val listener = new SparkListener {
      @volatile private var sentinel = -1
      override def onTaskEnd(end: SparkListenerTaskEnd): Unit = {
        if (end.taskMetrics != null) read.addAndGet(end.taskMetrics.inputMetrics.recordsRead)
        ()
      }
      override def onJobStart(start: SparkListenerJobStart): Unit =
        if (Option(start.properties).exists(_.getProperty("spark.jobGroup.id") == group))
          sentinel = start.jobId
      override def onJobEnd(end: SparkListenerJobEnd): Unit =
        if (end.jobId == sentinel) last.countDown()
    }
    context.addSparkListener(listener)
    try {
      body
      // Events arrive in order, so all of the body is in once this job is.
      context.setJobGroup(group, group)
      try context.parallelize(Seq(1), 1).count()
      finally context.clearJobGroup()
      last.await(30, TimeUnit.SECONDS) shouldBe true
      read.get
    } finally context.removeSparkListener(listener)
  }

  // A key is looked up in "north", where the slice is, while "south" holds 1000 rows in one file.
  private def searchRead(extra: Seq[(String, String)])(found: Option[MovedKeys.Found] => Unit) = {
    import spark.implicits._
    val path = s"$testBasePath/silver/search_${System.nanoTime()}"
    val south = (1 to 1000).map(i => (s"k$i", "south")) ++ extra
    (south :+ (("n1", "north")))
      .toDF("PK", "Region")
      .coalesce(1)
      .write
      .format("delta")
      .partitionBy("Region")
      .save(path)
    val table = DeltaTable.forPath(spark, path).toDF
    table.count()
    val partitions = Seq(PartitionValues("Region", Seq("north"), holdsNull = false))
    rowsRead {
      found(
        MovedKeys.find(
          Seq("k500").toDF("PK"),
          1,
          table,
          "PK",
          partitions,
          PartitionCondition(partitions, table.schema).get,
          expr("source.PK = target.PK"),
          HistoricClassification.BroadcastKeys
        )
      )
    }
  }

  test("the search reads the other partitions twice at most, the lookup and the check for copies") {
    val read = searchRead(Nil) { found =>
      found.map(_.partitions.head.values.toSet) shouldBe Some(Set("north", "south"))
      ()
    }
    info(s"rows read: $read")
    // Once to find the row and once to look for a copy of a key that stays.
    read should be < 2500L
  }

  test("the search stops in one pass on a key with two rows elsewhere") {
    val read = searchRead(Seq("k500" -> "south")) { found =>
      found.map(_.repeated > 0) shouldBe Some(true)
      ()
    }
    info(s"rows read: $read")
    read should be < 1500L
  }

  // 1 keeps everything on the grouped path when the slice has more unknown keys.
  private val collectLimits = Seq(1L, 3L, MovedKeys.CollectedKeys)

  for {
    collected <- collectLimits
    adaptive  <- Seq(true, false)
  } test(
    s"as many rows elsewhere as unknown keys all move, collected $collected, AQE $adaptive",
    RepeatedVariant.when(adaptive == (collected == 3L)): _*
  ) {
    val e = entity()
    load(e, three: _*)
    val moved = Seq(Rec(1, "a", "west"), Rec(2, "B", "west"), Rec(3, "c", "west"))

    spark.conf.set("spark.sql.adaptive.enabled", adaptive.toString)
    try
      summaries(Merge)(
        loadDf(e, frame(moved), strategy = Some(merge(1000, collected)))
      ) shouldBe Seq(metrics(records = 3, updated = 3))
    finally spark.conf.unset("spark.sql.adaptive.enabled")

    rows(e) shouldBe live(moved: _*)
  }

  for {
    collected <- collectLimits
    adaptive  <- Seq(true, false)
  } test(
    s"one row more than unknown keys stops the load, collected $collected, AQE $adaptive",
    RepeatedVariant.when(adaptive == (collected == 3L)): _*
  ) {
    val e = entity()
    load(e, three: _*)
    copy(e, "south")

    // Three unknown keys, four rows. Only the grouped path reads enough to count the keys.
    val said = if (collected >= 3) atLeastOne else "1 key(s)"
    spark.conf.set("spark.sql.adaptive.enabled", adaptive.toString)
    try
      stops(e, said, collectedKeys = collected)(
        frame(Seq(Rec(1, "A", "west"), Rec(2, "B", "west"), Rec(3, "C", "west")))
      )
    finally spark.conf.unset("spark.sql.adaptive.enabled")
  }

  test("a delivered key twice in the slice does not hide the number of rows elsewhere") {
    val e = entity()
    loadDf(e, keyed(e, ("k1", 1, "a", "north"), ("k2", 2, "b", "north")))
    append(e, read(e).where(col("ID") === 1).withColumn("Region", lit("south")).localCheckpoint())

    // Two rows in the slice and two elsewhere: all are read, and counted per key.
    stops(e, "1 key(s)")(keyed(e, ("k1", 1, "b", "west"), ("k1", 1, "c", "west")))
  }

  test("a key of another type than in the destination is not counted by the driver") {
    val e = entity()
    def run(records: (Long, Int, String, String)*) = {
      import spark.implicits._
      records
        .toDF(s"PK_${e.Destination}", "ID", "name", "Region")
        .withColumn("SeqNr", lit(100L))
    }
    loadDf(e, run((1L, 1, "a", "north"), (2L, 2, "b", "north")))
    def asInt(df: DataFrame) =
      df.withColumn(s"PK_${e.Destination}", col(s"PK_${e.Destination}").cast("int"))

    loadDf(e, asInt(run((1L, 1, "a", "south"))))
    rows(e) shouldBe Seq((1, "a", "south", false), (2, "b", "north", false))

    append(e, read(e).where(col("ID") === 1).withColumn("Region", lit("west")).localCheckpoint())
    stops(e, "1 key(s)")(asInt(run((1L, 1, "c", "east"))))
  }

  test("a load that searches elsewhere logs how long it took and how many keys move") {
    val e = entity()
    load(e, three: _*)
    def searches(records: Rec*) =
      messages(Merge)(load(e, records: _*)).filter(_.startsWith("Checked for keys outside"))

    def moving(records: Rec*) = searches(records: _*).map(_.split("ms, ").last)

    moving(Rec(1, "a", "south"), Rec(9, "i", "south")) shouldBe Seq("1 key(s) move.")
    // A new key that is nowhere else: the other partitions are read.
    moving(Rec(10, "j", "south")) shouldBe Seq("0 key(s) move.")
    // All keys are in the partitions of the slice, the line is there all the same.
    moving(Rec(9, "I", "south"), Rec(10, "j", "south")) shouldBe Seq("0 key(s) move.")
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    try moving(Rec(9, "i", "south")) shouldBe Seq("0 key(s) move.")
    finally spark.conf.unset("spark.sql.adaptive.enabled")
    // A load that stops says so itself.
    append(e, read(e).where(col("ID") === 1).withColumn("Region", lit("west")).localCheckpoint())
    messages(Merge) {
      an[RepeatedKeyException] should be thrownBy load(e, Rec(1, "a", "east"))
    }.filter(_.startsWith("Checked for keys outside")) shouldBe Nil
  }

  private val four = (1 to 4).map(i => Rec(i, s"v$i"))

  private def manyMoved(warned: Seq[String]) =
    warned.filter(_.contains("move to another partition"))

  // Loads four rows and then a slice of four records, of which the first `moving` move.
  private def warnedAfter(moving: Int, minimum: Long, collectedKeys: Long): Seq[String] = {
    val e = entity()
    // Rows of the records that move are in "north", which the slice does not have.
    val slice  = four.map(_.copy(region = "south"))
    val stored = four.map(r => if (r.id <= moving) r else r.copy(region = "south"))
    load(e, stored: _*)
    val strategy =
      merge(HistoricClassification.BroadcastKeys, collectedKeys, warnedMoves = minimum)
    val warned = warnings(Merge)(loadDf(e, frame(slice), strategy = Some(strategy)))
    rows(e) shouldBe live(slice: _*)
    manyMoved(warned).map(_.replace(e.getOutput.silver.toString, "<destination>"))
  }

  // 1 keeps everything on the grouped path.
  for (collected <- Seq(1L, MovedKeys.CollectedKeys)) {
    test(s"a load warns when more than half of its records move, collected $collected") {
      warnedAfter(3, 2, collected) shouldBe Seq(
        "3 key(s) of the 4 record(s) of the slice move to another partition in <destination>, " +
          "and their row in the old partition is no longer current. That is right when records " +
          "change partition. If the same key in another partition is another record, make the " +
          "partition column a \"businesskey\". A key that the source delivers has to differ per " +
          "partition itself."
      )
      warnedAfter(3, 3, collected) should have size 1
      warnedAfter(2, 2, collected) shouldBe Nil
      warnedAfter(3, 4, collected) shouldBe Nil
    }
  }

  test("a load with few moving keys, or with only new keys, raises no warning") {
    val e = entity()
    load(e, four: _*)
    // Under the default minimum.
    manyMoved(warnings(Merge)(load(e, four.map(_.copy(region = "south")): _*))) shouldBe Nil

    val added = (5 to 8).map(i => Rec(i, s"v$i", "west"))
    val strategy = merge(HistoricClassification.BroadcastKeys, warnedMoves = 1)
    manyMoved(
      warnings(Merge)(loadDf(e, frame(added), strategy = Some(strategy)))
    ) shouldBe Nil
  }

  /** Runs the loads at the same moment. */
  private def together(loads: Seq[() => Unit]): Unit = {
    val pool = Executors.newFixedThreadPool(loads.size)
    val gate = new CyclicBarrier(loads.size)
    val tasks = loads.map { l =>
      new Callable[Unit] {
        def call(): Unit = {
          gate.await()
          l()
        }
      }
    }
    try pool.invokeAll(tasks.asJava).asScala.foreach(_.get())
    finally pool.shutdown()
  }

  // Keys of its own per region: four rows of which two change every round, and a new key a round.
  private def part(region: String, first: Int, round: Int): Seq[Rec] =
    (0 until 4 + round).map { i =>
      Rec(first + i, s"v${if (i < 2) round else 0}", region, seq = 100L + round)
    }

  for (processType <- Seq("full", "merge", "historic")) {
    test(s"$processType: partitions load one table at the same time") {
      val shared = Some(s"shared_${processType}_$randomPrefix")
      def writer() = entity(processType = processType, destination = shared)
      val all     = Seq((writer(), "north", 0), (writer(), "south", 100))
      all.foreach { case (e, region, first) => load(e, part(region, first, 0): _*) }

      for (round <- 1 to 2) {
        together(all.map { case (e, region, first) =>
          () => {
            val strategy = Some(e.ProcessType)
            loadDf(e, frame(part(region, first, round)), strategy = strategy)
          }
        })

        val table = read(all.head._1)
        val now =
          if (processType == "historic") table.where(col(p("IsCurrent"))) else table
        now
          .select("ID", "name", "Region")
          .collect()
          .map(r => (r.getInt(0), r.getString(1), r.getString(2)))
          .sortBy(_._1) shouldBe
          all
            .flatMap { case (_, region, first) => part(region, first, round) }
            .map(r => (r.id, r.name, r.region))
            .toArray
      }
    }
  }

  test("an empty slice changes nothing") {
    val e = entity(deletes = true)
    load(e, three: _*)
    reported(e) shouldBe Seq(metrics(records = 0))
    rows(e) shouldBe live(three: _*)
  }
}
