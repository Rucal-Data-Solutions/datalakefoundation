package datalake.processing

import io.delta.tables.DeltaTable
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{ DataFrame, SparkSession }
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.StreamingQuery
import org.apache.spark.sql.types.{ BinaryType, StructType }
import org.apache.spark.storage.StorageLevel
import org.scalatest.funsuite.AnyFunSuite
import datalake.core.ConcurrentLoadException
import datalake.metadata._

/** A Historic load on an existing destination is one merge. */
class HistoricOneMergeSpec extends AnyFunSuite with SparkSessionTest with SummaryCapture {

  private var nextId = 9900

  private case class Rec(id: Int, name: String, region: String = "north", seq: Long = 100L)

  private def p(column: String): String = s"$randomPrefix$column"

  private def entity(
      deletes: Boolean = false,
      partitioned: Boolean = true,
      partitionInKey: Boolean = false,
      table: Boolean = false,
      partitions: Seq[String] = Nil
  ): Entity = {
    nextId += 1
    val region =
      if (partitionInKey) """{ "name": "Region", "fieldroles": ["businesskey", "partition"] }"""
      else if (partitioned) """{ "name": "Region", "fieldroles": ["partition"] }"""
      else """{ "name": "Region" }"""
    val columns =
      if (partitions.isEmpty) region
      else
        partitions
          .map(c => s"""{ "name": "$c", "fieldroles": ["partition"] }""")
          .mkString(",")
    val silver =
      if (table) {
        spark.sql("CREATE DATABASE IF NOT EXISTS one_merge_db")
        s""", "silver_table": "one_merge_db.t_${nextId}_$randomPrefix""""
      } else ""
    val settings = new StringMetadataSettings()
    settings.initialize(s"""
    {
      "environment": {
        "name": "ONEMERGE", "timezone": "Europe/Amsterdam",
        "root_folder": "${testBasePath.replace("\\", "/")}",
        "raw_path": "/$${connection}/$${entity}", "bronze_path": "/$${connection}/$${entity}",
        "silver_path": "/$${connection}/$${destination}",
        "systemfield_prefix": "$randomPrefix", "output_method": "paths"
      },
      "connections": [{ "name": "test_connection", "enabled": true, "settings": {} }],
      "entities": [{
        "id": $nextId, "name": "one_merge_$nextId", "enabled": true,
        "connection": "test_connection", "processtype": "historic",
        "watermark": [ { "column_name": "SeqNr", "operation": "or", "operation_group": 0,
            "expression": "'$${last_value}'" } ],
        "columns": [ { "name": "ID", "fieldroles": ["businesskey"] }, $columns ],
        "settings": { "delete_missing": $deletes $silver }, "transformations": []
      }]
    }""")
    new Metadata(settings, override_env).getEntity(nextId)
  }

  private def open(e: Entity): DeltaTable = e.getOutput.silver match {
    case PathLocation(path)  => DeltaTable.forPath(spark, path)
    case TableLocation(name) => DeltaTable.forName(spark, name)
  }

  private def sqlName(e: Entity): String = e.getOutput.silver match {
    case PathLocation(path)  => s"delta.`$path`"
    case TableLocation(name) => name
  }

  private def read(e: Entity): DataFrame = spark.read.table(sqlName(e))

  private def version(e: Entity): Long =
    open(e).history(1).head().getAs[Long]("version")

  private def append(e: Entity, rows: DataFrame): Unit = {
    val writer = rows.write.format("delta").mode("append")
    e.getOutput.silver match {
      case PathLocation(path)  => writer.save(path)
      case TableLocation(name) => writer.saveAsTable(name)
    }
  }

  /** Historic with the test entry. */
  private def historic(
      beforeMerge: () => Unit = () => (),
      broadcastRows: Long = HistoricClassification.BroadcastKeys,
      warnedMoves: Long = MovedKeys.WarnedMoves
  ): ProcessStrategy =
    new ProcessStrategy {
      override val Name: String = "hookedhistoric"

      def Process(
          processing: Processing
      )(implicit spark: SparkSession): Option[StreamingQuery] =
        Historic.run(processing, beforeMerge, broadcastRows, warnedMoves)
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
      .Process(strategy.getOrElse(Historic))
    ()
  }

  private def frame(records: Seq[Rec]): DataFrame = {
    import spark.implicits._
    records.map(r => (r.id, r.seq, r.region, r.name)).toDF("ID", "SeqNr", "Region", "name")
  }

  private def load(e: Entity, records: Seq[Rec], time: Option[String] = None): Unit =
    loadDf(e, frame(records), time)

  /** Current rows as (id, name, region), sorted, duplicates included. */
  private def current(e: Entity): Seq[(Int, String, String)] =
    read(e)
      .where(col(p("IsCurrent")))
      .select("ID", "name", "Region")
      .collect()
      .map(r => (r.getInt(0), r.getString(1), r.getString(2)))
      .toSeq
      .sortBy(x => (x._1, x._2))

  private def cur(records: Rec*) =
    records.map(r => (r.id, r.name, r.region)).sortBy(x => (x._1, x._2))

  /** Loads `records` with `action` running between classification and merge, and expects the load
    * to stop without a commit.
    */
  private def stopped(e: Entity, records: DataFrame)(action: => Unit): Unit = {
    var after = -1L
    val error = intercept[ConcurrentLoadException] {
      loadDf(e, records, strategy = Some(historic { () => action; after = version(e) }))
    }
    error.getMessage should include("Nothing was written")
    error.getMessage should include("run the load again")
    Iterator
      .iterate(error.getCause)(_.getCause)
      .takeWhile(_ != null)
      .take(20)
      .map(_.getMessage)
      .mkString(" / ") should include("DATALAKE_HISTORIC_CONFLICT")
    version(e) shouldBe after
    ()
  }

  private val time = Some("2025-05-05T12:00:00")
  private val three = Seq(Rec(1, "a"), Rec(2, "b"), Rec(3, "c", "south"))

  test("same slice and time twice writes nothing the second time") {
    val e = entity(deletes = true)
    load(e, three)
    val slice = Seq(Rec(1, "A", seq = 200L), Rec(2, "b"), Rec(4, "d", seq = 200L))
    load(e, slice, time)
    val v = version(e)
    summaries(Historic)(load(e, slice, time)) shouldBe Seq(metrics(records = 3, unchanged = 3))
    version(e) shouldBe v
    current(e).map(_._1) shouldBe Seq(1, 2, 3, 4)
  }

  Seq(false, true).foreach { table =>
    val destination = if (table) "table" else "path"

    test(
      s"new, changed and missing keys are one commit, also in Change Data Feed, $destination",
      RepeatedVariant.when(!table): _*
    ) {
      val e = entity(deletes = true, table = table)
      load(e, three)
      spark.sql(
        s"ALTER TABLE ${sqlName(e)} SET TBLPROPERTIES ('delta.enableChangeDataFeed' = true)"
      )
      val v = version(e)
      summaries(Historic)(
        load(e, Seq(Rec(1, "A", seq = 200L), Rec(3, "c", "south"), Rec(4, "d", seq = 200L)))
      ) shouldBe Seq(metrics(records = 3, inserted = 1, updated = 1, deleted = 1, unchanged = 1))
      version(e) shouldBe v + 1
      val changes = spark.read
        .option("readChangeFeed", "true")
        .option("startingVersion", v + 1)
        .table(sqlName(e))
        .groupBy("_change_type")
        .count()
        .collect()
        .map(r => r.getString(0) -> r.getLong(1))
        .toMap
      changes shouldBe Map("insert" -> 2L, "update_preimage" -> 2L, "update_postimage" -> 2L)
    }

    test(s"a moved key and an unchanged load on a $destination", RepeatedVariant.when(!table): _*) {
      val e = entity(table = table)
      load(e, three)
      val v = version(e)
      load(e, Seq(Rec(1, "a", "south", 200L)))
      version(e) shouldBe v + 1
      current(e) shouldBe cur(Rec(1, "a", "south"), Rec(2, "b"), Rec(3, "c", "south"))
      load(e, Seq(Rec(1, "a", "south", 200L)))
      version(e) shouldBe v + 1
    }
  }

  Seq(false, true).foreach { deletes =>
    test(
      s"nothing changed gives no commit, delete_missing $deletes",
      RepeatedVariant.when(!deletes): _*
    ) {
      val e = entity(deletes)
      load(e, three)
      val v = version(e)
      load(e, three)
      summaries(Historic)(load(e, Nil)) shouldBe Seq(metrics(records = 0))
      version(e) shouldBe v
    }

    Seq(false, true).foreach { oldInSlice =>
      test(
        s"a key that moves, delete_missing $deletes, old partition in slice $oldInSlice",
        RepeatedVariant.when(deletes != oldInSlice): _*
      ) {
        val e = entity(deletes)
        load(e, three :+ Rec(5, "e", "east"))
        val anchor = if (oldInSlice) Seq(Rec(2, "b")) else Nil
        val moved = Rec(1, "a", "south", 200L)
        val v = version(e)
        val reported = summaries(Historic)(
          load(e, anchor ++ Seq(moved, Rec(3, "c", "south")))
        )
        reported shouldBe Seq(
          metrics(records = anchor.size + 2L, updated = 1, unchanged = anchor.size + 1L)
        )
        version(e) shouldBe v + 1
        // Row 2 stays, the old partition of the moved key is no part of the delete scope.
        current(e) shouldBe cur(moved, Rec(2, "b"), Rec(3, "c", "south"), Rec(5, "e", "east"))
        read(e).where(col(p("deleted"))).count() shouldBe 0
        read(e).where(col("ID") === 1).count() shouldBe 2
      }
    }
  }

  test("a load that searches elsewhere logs how long it took and how many keys move") {
    val e = entity()
    load(e, three)

    messages(Historic)(load(e, Seq(Rec(1, "a", "south", 200L), Rec(9, "i", "south"))))
      .filter(_.startsWith("Checked for keys outside"))
      .map(_.split("ms, ").last) shouldBe Seq("1 key(s) move.")
  }

  private val four = (1 to 4).map(i => Rec(i, s"v$i"))

  private def manyMoved(warned: Seq[String]) =
    warned.filter(_.contains("move to another partition"))

  // Loads four rows and then a slice of four records, of which the first `moving` move.
  private def warnedAfter(moving: Int, minimum: Long): Seq[String] = {
    val e = entity()
    // Rows of the records that move are in "north", which the slice does not have.
    val slice  = four.map(_.copy(region = "south"))
    val stored = four.map(r => if (r.id <= moving) r else r.copy(region = "south"))
    load(e, stored)
    val warned = warnings(Historic)(
      loadDf(e, frame(slice), strategy = Some(historic(warnedMoves = minimum)))
    )
    current(e) shouldBe cur(slice: _*)
    manyMoved(warned).map(_.replace(e.getOutput.silver.toString, "<destination>"))
  }

  test("a load warns when more than half of its records move") {
    warnedAfter(3, 2) shouldBe Seq(
      "3 key(s) of the 4 record(s) of the slice move to another partition in <destination>, " +
        "and their row in the old partition is no longer current. That is right when records " +
        "change partition. If the same key in another partition is another record, make the " +
        "partition column a \"businesskey\". A key that the source delivers has to differ per " +
        "partition itself."
    )
    warnedAfter(3, 3) should have size 1
    warnedAfter(2, 2) shouldBe Nil
    warnedAfter(3, 4) shouldBe Nil
  }

  test("a load with few moving keys, or with only new keys, raises no warning") {
    val e = entity()
    load(e, four)
    // Under the default minimum.
    manyMoved(warnings(Historic)(load(e, four.map(_.copy(region = "south"))))) shouldBe Nil

    val added = (5 to 8).map(i => Rec(i, s"v$i", "west"))
    manyMoved(
      warnings(Historic)(
        loadDf(e, frame(added), strategy = Some(historic(warnedMoves = 1)))
      )
    ) shouldBe Nil
  }

  private def keyed(e: Entity, rows: (String, Int, String, String)*): DataFrame = {
    import spark.implicits._
    rows
      .toDF(s"PK_${e.Destination}", "ID", "name", "Region")
      .withColumn("SeqNr", lit(100L))
  }

  test("a delivered key is looked up elsewhere, also with the partition in the business key") {
    val e = entity(partitionInKey = true)
    loadDf(e, keyed(e, ("k1", 1, "a", "north"), ("k2", 2, "b", "north")))
    loadDf(e, keyed(e, ("k1", 1, "a", "south")))
    current(e) shouldBe Seq((1, "a", "south"), (2, "b", "north"))
  }

  test("a computed key with the partition in the business key is not looked up elsewhere") {
    val e = entity(partitionInKey = true)
    load(e, three)
    // Without the data files of the other partition a look there fails.
    read(e)
      .where(col("Region") === "north")
      .select(input_file_name())
      .distinct()
      .collect()
      .foreach(r => new java.io.File(new java.net.URI(r.getString(0))).delete() shouldBe true)

    load(e, Seq(Rec(1, "a", "south")))

    an[Exception] should be thrownBy read(e).collect()
    read(e)
      .where(col("Region") === "south" && col(p("IsCurrent")))
      .select("ID")
      .collect()
      .map(_.getInt(0))
      .sorted shouldBe Array(1, 3)
  }

  test("an empty partition column in the business key is matched") {
    val e = entity(deletes = true, partitionInKey = true)
    val start = Seq(Rec(1, "a", null), Rec(2, "b"))
    load(e, start)
    val v = version(e)
    load(e, start)
    version(e) shouldBe v
    summaries(Historic)(load(e, Seq(Rec(1, "A", null, 200L), Rec(2, "b")))) shouldBe
      Seq(metrics(records = 2, updated = 1, unchanged = 1))
    current(e) shouldBe cur(Rec(1, "A", null), Rec(2, "b"))
  }

  test("null partition values are matched") {
    val e = entity(deletes = true)
    val start = Seq(Rec(1, "a", null), Rec(2, "b", null), Rec(3, "c"))
    load(e, start)
    val v = version(e)
    load(e, start)
    version(e) shouldBe v
    load(e, Seq(Rec(1, "A", null, 200L), Rec(2, "b", null, 200L)))
    current(e) shouldBe cur(Rec(1, "A", null), Rec(2, "b", null), Rec(3, "c"))
    // From null to a value and back.
    load(e, Seq(Rec(1, "A", "north", 300L)))
    load(e, Seq(Rec(3, "c", null, 300L)))
    current(e).map(x => x._1 -> Option(x._3)) shouldBe
      Seq(1 -> Some("north"), 2 -> None, 3 -> None)
  }

  test("changes with nothing missing keep the unchanged rows, the delete clause is there") {
    val e = entity(deletes = true)
    load(e, three)
    summaries(Historic)(
      load(e, Seq(Rec(1, "A", seq = 200L), Rec(2, "b"), Rec(3, "c", "south")))
    ) shouldBe Seq(metrics(records = 3, updated = 1, unchanged = 2))
    current(e) shouldBe cur(Rec(1, "A"), Rec(2, "b"), Rec(3, "c", "south"))
    read(e).where(col(p("deleted"))).count() shouldBe 0

    val commit = open(e).history(1).head()
    commit.getAs[String]("operation") shouldBe "MERGE"
    commit
      .getAs[scala.collection.Map[String, String]]("operationParameters")(
        "notMatchedBySourcePredicates"
      ) should include("actionType")
  }

  test("a load with only missing keys is one commit") {
    val e = entity(deletes = true)
    load(e, three)
    val v = version(e)
    summaries(Historic)(load(e, Seq(Rec(1, "a"), Rec(3, "c", "south")))) shouldBe
      Seq(metrics(records = 2, deleted = 1, unchanged = 2))
    version(e) shouldBe v + 1
    current(e) shouldBe cur(Rec(1, "a"), Rec(3, "c", "south"))
  }

  Seq(1L, HistoricClassification.BroadcastKeys).foreach { limit =>
    test(s"delete_missing counts the rows without a key that it closes, broadcast $limit") {
      val e = entity(deletes = true, partitioned = false)
      loadDf(e, keyed(e, ("k1", 1, "a", "n"), (null, 2, "b", "n"), ("k3", 3, "c", "n")))
      def run(rows: (String, Int, String, String)*) =
        summaries(Historic)(
          loadDf(e, keyed(e, rows: _*), strategy = Some(historic(broadcastRows = limit)))
        )

      run(("k1", 1, "a", "n"), ("k3", 3, "c", "n")) shouldBe
        Seq(metrics(records = 2, deleted = 1, unchanged = 2))
      current(e).map(_._1) shouldBe Seq(1, 3)

      loadDf(e, keyed(e, (null, 4, "d", "n"), ("k1", 1, "a", "n"), ("k3", 3, "c", "n")))
      // The slice has a row without a key too: the stored one is closed, the new one added.
      run((null, 5, "e", "n"), ("k1", 1, "a", "n"), ("k3", 3, "c", "n")) shouldBe
        Seq(metrics(records = 3, inserted = 1, deleted = 1, unchanged = 2))
      current(e).map(_._1) shouldBe Seq(1, 3, 5)
    }
  }

  test("duplicate current rows are all closed and one version is added") {
    val e = entity()
    load(e, three)
    append(e, read(e).where(col("ID") === 1))
    append(e, read(e).where(col("ID") === 2))
    val v = version(e)
    val (reported, warned) = logged(Historic)(load(e, Seq(Rec(1, "a"), Rec(2, "B"))))
    warned.count(_.contains("2 keys had more than one current row")) shouldBe 1
    reported shouldBe Seq(metrics(records = 2, updated = 2))
    version(e) shouldBe v + 1
    current(e) shouldBe cur(Rec(1, "a"), Rec(2, "B"), Rec(3, "c", "south"))
  }

  test("duplicate current rows of a moved key are all closed") {
    val e = entity()
    load(e, three)
    append(e, read(e).where(col("ID") === 1))
    load(e, Seq(Rec(1, "a", "south", 200L)))
    current(e) shouldBe cur(Rec(1, "a", "south"), Rec(2, "b"), Rec(3, "c", "south"))
  }

  for (dv <- Seq(false, true); deletes <- Seq(false, true)) {
    val repeat = RepeatedVariant.when(dv != deletes)

    def table(): Entity = {
      val e = entity(deletes)
      load(e, three)
      if (dv)
        spark.sql(
          s"ALTER TABLE ${sqlName(e)} SET TBLPROPERTIES ('delta.enableDeletionVectors' = true)"
        )
      e
    }

    // With delete_missing a load has to hold every key that it must not delete.
    def complete(changes: Rec*): Seq[Rec] =
      if (deletes) three.filterNot(r => changes.exists(_.id == r.id)) ++ changes else changes

    test(
      s"a normal load raises nothing, dv $dv, deletes $deletes",
      repeat: _*
    ) {
      val e = table()
      load(e, complete(Rec(1, "A"), Rec(4, "d")))
      current(e) shouldBe cur(Rec(1, "A"), Rec(2, "b"), Rec(3, "c", "south"), Rec(4, "d"))
    }

    test(
      s"another load adds the new key with another value, dv $dv, deletes $deletes",
      repeat: _*
    ) {
      val e = table()
      stopped(e, frame(Seq(Rec(4, "d"), Rec(1, "A"))))(load(e, complete(Rec(4, "other"))))
      current(e) shouldBe cur(Rec(1, "a"), Rec(2, "b"), Rec(3, "c", "south"), Rec(4, "other"))
    }

    test(s"another load applies the same change, dv $dv, deletes $deletes", repeat: _*) {
      val e = table()
      stopped(e, frame(Seq(Rec(1, "A"), Rec(4, "d"))))(load(e, complete(Rec(1, "A"))))
    }

    test(
      s"another load closes the row that was to be closed, dv $dv, deletes $deletes",
      repeat: _*
    ) {
      val e = table()
      stopped(e, frame(Seq(Rec(1, "A")))) {
        open(e).update(col("ID") === 1, Map(p("IsCurrent") -> lit(false)))
      }
    }

    test(
      s"another load moves the changed key away, dv $dv, deletes $deletes",
      repeat: _*
    ) {
      val e = table()
      stopped(e, frame(Seq(Rec(1, "A"))))(load(e, complete(Rec(1, "a", "south", 200L))))
    }

    test(s"another load moves the same key, dv $dv, deletes $deletes", repeat: _*) {
      val e = table()
      stopped(e, frame(Seq(Rec(1, "a", "south"))))(load(e, complete(Rec(1, "x", "south", 200L))))
      current(e) shouldBe cur(Rec(1, "x", "south"), Rec(2, "b"), Rec(3, "c", "south"))
    }

    test(s"another load closes the moved key, dv $dv, deletes $deletes", repeat: _*) {
      val e = table()
      stopped(e, frame(Seq(Rec(1, "a", "south")))) {
        open(e).update(col("ID") === 1, Map(p("IsCurrent") -> lit(false)))
      }
    }

    test(
      s"another load that changes other keys or adds the same new row passes, dv $dv, deletes $deletes",
      repeat: _*
    ) {
      val e = table()
      loadDf(
        e,
        frame(complete(Rec(1, "A"), Rec(4, "d"))),
        strategy = Some(historic(() => load(e, complete(Rec(2, "B"), Rec(4, "d")))))
      )
      current(e) shouldBe cur(Rec(1, "A"), Rec(2, "B"), Rec(3, "c", "south"), Rec(4, "d"))
    }
  }

  test("a stray row of a changed key in the partition of a moved key does not stop the load") {
    import spark.implicits._
    val e = entity()
    def delivered(rows: (Int, String, String, String)*): DataFrame =
      rows.toDF("ID", "name", "Region", p("SourceHash")).withColumn("SeqNr", lit(100L))
    loadDf(e, delivered((1, "a", "north", "h1"), (9, "i", "east", "h9")))
    // Key 1 also has a row in a partition that only the move of key 9 brings into the merge.
    append(
      e,
      read(e)
        .where(col("ID") === 1)
        .withColumn("Region", lit("east"))
        .withColumn(p("SourceHash"), lit("h2"))
    )

    loadDf(e, delivered((1, "A", "north", "h2"), (9, "i", "west", "h9b")))

    current(e) shouldBe
      Seq((1, "A", "north"), (1, "a", "east"), (9, "i", "west")).sortBy(x => (x._1, x._2))
  }

  private def state(e: Entity) = read(e).collect().map(_.toString).sorted.toSeq

  Seq(
    "unchanged"                  -> Seq(("k1", 1, "a", "north"), ("k1", 1, "a", "north")),
    "changed"                    -> Seq(("k1", 1, "A", "north"), ("k1", 1, "A", "north")),
    "half changed"               -> Seq(("k1", 1, "a", "north"), ("k1", 1, "A", "north")),
    "moved to another partition" -> Seq(("k1", 1, "a", "south"), ("k1", 1, "a", "south"))
  ).foreach { case (what, rows) =>
    test(s"a delivered key twice in the slice fails when the key is there already, $what") {
      val e = entity()
      loadDf(e, keyed(e, ("k1", 1, "a", "north"), ("k2", 2, "b", "north")))
      val before = state(e)
      val v = version(e)
      intercept[DuplicateBusinesskeyException](
        loadDf(e, keyed(e, rows: _*))
      ).getMessage should include("for 1 key(s)")
      version(e) shouldBe v
      state(e) shouldBe before
    }
  }

  test("a delivered key twice in the slice that is new is added twice") {
    val e = entity()
    loadDf(e, keyed(e, ("k1", 1, "a", "north")))
    summaries(Historic)(
      loadDf(e, keyed(e, ("k9", 9, "z", "north"), ("k9", 9, "z", "north")))
    ) shouldBe
      Seq(metrics(records = 2, inserted = 2))
    current(e).map(_._1) shouldBe Seq(1, 9, 9)
  }

  test("a delivered hash decides what changed and is stored as it is") {
    import spark.implicits._
    val e = entity()
    def delivered(rows: (Int, String, String)*): DataFrame =
      rows
        .toDF("ID", "name", p("SourceHash"))
        .withColumn("Region", lit("north"))
        .withColumn("SeqNr", lit(100L))
    loadDf(e, delivered((1, "a", "h1"), (2, "b", "h2")))
    val v = version(e)
    loadDf(e, delivered((1, "other", "h1"), (2, "b", "h2")))
    version(e) shouldBe v
    loadDf(e, delivered((1, "A", "h1"), (2, "B", "h3")))
    version(e) shouldBe v + 1
    current(e).map(x => x._1 -> x._2) shouldBe Seq(1 -> "a", 2 -> "B")
    read(e).select(p("SourceHash")).as[String].collect().sorted shouldBe Array("h1", "h2", "h3")
    HashMigration.marker(e.getOutput.silver)(spark) shouldBe None
  }

  private def nested(rows: Seq[(Int, String)], extra: Boolean): DataFrame = {
    import spark.implicits._
    val base =
      rows.toDF("ID", "name").withColumn("Region", lit("north")).withColumn("SeqNr", lit(100L))
    if (extra)
      base
        .withColumn("s", struct(col("name").as("x"), lit(1).as("y")))
        .withColumn("added", lit("new"))
    else base.withColumn("s", struct(col("name").as("x")))
  }

  test("a nested field that the slice lacks fails before anything is written") {
    val e = entity()
    loadDf(e, nested(Seq((1, "a"), (2, "b")), extra = true))
    val v = version(e)
    val error = intercept[datalake.core.DatalakeException](
      loadDf(e, nested(Seq((1, "A"), (3, "c")), extra = false).withColumn("added", lit("new")))
    )
    error.getMessage should include("s.y")
    version(e) shouldBe v
  }

  private val autoMerge = "spark.databricks.delta.schema.autoMerge.enabled"

  private def evolving[T](evolve: Boolean)(body: => T): T = {
    spark.conf.set(autoMerge, evolve.toString)
    try body
    finally spark.conf.unset(autoMerge)
  }

  Seq(false, true).foreach { evolve =>
    test(s"a new column, autoMerge $evolve") {
      val e = entity()
      load(e, three)
      evolving(evolve) {
        val slice = frame(Seq(Rec(1, "A"), Rec(2, "b"), Rec(4, "d")))
          .withColumn("added", lit("new"))
        loadDf(e, slice)
        read(e).schema.fieldNames.contains("added") shouldBe evolve
        current(e).map(_._2) shouldBe Seq("A", "b", "c", "d")
        val v = version(e)
        loadDf(e, slice)
        version(e) shouldBe v
      }
    }
  }

  test("a new nested field is left out without autoMerge") {
    val e = entity()
    loadDf(e, nested(Seq((1, "a"), (2, "b")), extra = false))
    loadDf(e, nested(Seq((1, "A"), (2, "b"), (3, "c")), extra = true))
    read(e).schema("s").dataType.asInstanceOf[StructType].fieldNames.toSeq shouldBe Seq("x")
    read(e).where(col(p("IsCurrent"))).count() shouldBe 3
    val v = version(e)
    loadDf(e, nested(Seq((1, "A"), (3, "c")), extra = true))
    version(e) shouldBe v
  }

  test("a new nested field with autoMerge fails in Delta and writes nothing") {
    val e = entity()
    loadDf(e, nested(Seq((1, "a"), (2, "b")), extra = false))
    val v = version(e)
    evolving(true) {
      intercept[org.apache.spark.sql.AnalysisException](
        loadDf(e, nested(Seq((1, "A"), (3, "c")), extra = true))
      )
    }
    version(e) shouldBe v
  }

  test("a slice type that differs from the column is cast") {
    val e = entity()
    load(e, three)
    loadDf(e, frame(Seq(Rec(1, "A"), Rec(4, "d"))).withColumn("ID", col("ID").cast("long")))
    current(e).map(_._1) shouldBe Seq(1, 2, 3, 4)
    read(e).schema("ID").dataType.typeName shouldBe "integer"
  }

  Seq(false, true).foreach { changes =>
    test(s"a missing column fails before anything is written, with changes $changes") {
      val e = entity()
      load(e, three)
      // So that a conversion of the hashes would commit first.
      spark.sql(
        s"ALTER TABLE ${sqlName(e)} UNSET TBLPROPERTIES ('${HashMigration.Property}')"
      )
      open(e).update(col("ID") === 2, Map(p("SourceHash") -> lit("0" * 64)))
      val v = version(e)
      val slice = if (changes) Seq(Rec(1, "B")) else Seq(Rec(1, "a"))
      val error = intercept[datalake.core.DatalakeException](
        loadDf(e, frame(slice).drop("name"))
      )
      error.getMessage should include("lacks the column(s) name of")
      version(e) shouldBe v
    }
  }

  Seq(1L, HistoricClassification.BroadcastKeys).foreach { limit =>
    test(s"all role combinations with broadcast limit $limit") {
      val e = entity(deletes = true)
      load(e, (1 to 20).map(i => Rec(i, s"v$i")))
      def run(slice: Seq[Rec]) =
        summaries(Historic)(
          loadDf(e, frame(slice), strategy = Some(historic(broadcastRows = limit)))
        )
      val slice = (1 to 4).map(i => Rec(i, s"v$i")) ++
        (5 to 7).map(i => Rec(i, s"w$i", seq = 200L)) ++
        (21 to 60).map(i => Rec(i, s"v$i", seq = 200L))
      run(slice) shouldBe Seq(
        metrics(records = 47, inserted = 40, updated = 3, deleted = 13, unchanged = 4)
      )
      current(e) should have size 47
      // Versions and unchanged rows, then a move.
      run(slice.take(6).map(_.copy(name = "z"))).head("updated") shouldBe 6
      run(Seq(Rec(1, "z", "south", 300L))).head("updated") shouldBe 1
      current(e).count(_._1 == 1) shouldBe 1
    }
  }

  test("a load releases what it keeps in memory") {
    val e = entity()
    load(e, three)
    val before = spark.sparkContext.getPersistentRDDs.keySet

    // What the load holds when it merges. getPersistentRDDs has weak references, so keep them.
    def atMerge(slice: Seq[Rec]): Seq[RDD[_]] = {
      var held = Seq.empty[RDD[_]]
      val capture = () =>
        held = spark.sparkContext.getPersistentRDDs.values.toSeq.filterNot { rdd =>
          before(rdd.id) || Option(rdd.name).exists(_.startsWith("Delta Table State"))
        }
      loadDf(e, frame(slice), strategy = Some(historic(capture)))
      held
    }

    val plain = atMerge(Seq(Rec(1, "A")))
    val searched = atMerge(Seq(Rec(4, "d", seq = 200L)))
    // The slice has no row in the partition that holds key 1.
    val moved = atMerge(Seq(Rec(1, "A", "south", 200L), Rec(5, "e", "south", 200L)))
    // Key 1 did move.
    read(e)
      .where(col("ID") === 1)
      .select("Region", p("IsCurrent"))
      .collect()
      .map(r => (r.getString(0), r.getBoolean(1)))
      .toSet shouldBe Set(("north", false), ("south", true))

    plain should not be empty
    (plain ++ searched ++ moved).filter(_.getStorageLevel != StorageLevel.NONE) shouldBe empty
    // The frames of the search for moved keys are gone before the merge.
    searched.size shouldBe plain.size
    moved.size shouldBe plain.size
  }

  private def withAnsi[T](ansi: Boolean)(body: => T): T = {
    spark.conf.set("spark.sql.ansi.enabled", ansi.toString)
    try body
    finally spark.conf.unset("spark.sql.ansi.enabled")
  }

  // The destination holds the key as int, later slices deliver it in another type.
  private def typedKeys(e: Entity, keyType: String, rows: (Long, Int, String, String)*) = {
    import spark.implicits._
    val asText = concat(lit("0"), col("key").cast("string"))
    rows
      .toDF("key", "ID", "name", "Region")
      .select(
        (if (keyType == "string") asText else col("key").cast(keyType))
          .as(s"PK_${e.Destination}"),
        col("ID"),
        col("name"),
        col("Region"),
        lit(100L).as("SeqNr")
      )
  }

  private def intKeys(): Entity = {
    val e = entity()
    loadDf(e, typedKeys(e, "int", (7, 7, "a", "north"), (8, 8, "b", "north")))
    e
  }

  Seq(true, false).foreach { ansi =>
    test(s"a delivered hash that is not text, ANSI $ansi", RepeatedVariant.when(!ansi): _*) {
      withAnsi(ansi) {
        import spark.implicits._
        val e = entity(deletes = true)
        def hashed(rows: (Int, String)*): DataFrame =
          rows
            .toDF("ID", "name")
            .withColumn("Region", lit("north"))
            .withColumn("SeqNr", lit(100L))
            .withColumn(p("SourceHash"), unhex(sha2(col("name"), 256)))
        loadDf(e, hashed((1, "a"), (2, "b"), (3, "c")))
        val v = version(e)
        loadDf(e, hashed((1, "a"), (2, "b"), (3, "c")))
        version(e) shouldBe v

        summaries(Historic)(loadDf(e, hashed((1, "A"), (2, "b"), (4, "d")))) shouldBe
          Seq(metrics(records = 3, inserted = 1, updated = 1, deleted = 1, unchanged = 1))
        version(e) shouldBe v + 1
        current(e).map(x => x._1 -> x._2) shouldBe Seq(1 -> "A", 2 -> "b", 4 -> "d")
        read(e).schema(p("SourceHash")).dataType shouldBe BinaryType
      }
    }

    test(
      s"a delivered key as text against an int column, ANSI $ansi",
      RepeatedVariant.when(!ansi): _*
    ) {
      withAnsi(ansi) {
        val e = intKeys()
        def run(rows: (Long, Int, String, String)*) =
          summaries(Historic)(loadDf(e, typedKeys(e, "string", rows: _*)))
        val v = version(e)

        run((7, 7, "a", "north"), (8, 8, "b", "north")) shouldBe
          Seq(metrics(records = 2, unchanged = 2))
        version(e) shouldBe v

        run((7, 7, "A", "north"), (8, 8, "b", "north")) shouldBe
          Seq(metrics(records = 2, updated = 1, unchanged = 1))
        version(e) shouldBe v + 1

        run((9, 9, "c", "north")) shouldBe Seq(metrics(records = 1, inserted = 1))
        run((7, 7, "A", "south")) shouldBe Seq(metrics(records = 1, updated = 1))

        current(e) shouldBe Seq((7, "A", "south"), (8, "b", "north"), (9, "c", "north"))
        read(e).count() shouldBe 5
      }
    }

    test(s"a delivered key that does not fit the column fails and writes nothing, ANSI $ansi") {
      withAnsi(ansi) {
        val e = intKeys()
        val v = version(e)
        val before = state(e)
        // Cut to an int this is key 7, and the content is that of row 7.
        an[Exception] should be thrownBy loadDf(
          e,
          typedKeys(e, "long", ((1L << 32) + 7, 7, "a", "north"))
        )
        version(e) shouldBe v
        state(e) shouldBe before
      }
    }
  }

  test("a destination that has the key column in another case") {
    val e = entity(deletes = true)
    load(e, three)
    val key = s"PK_${e.Destination}"
    val renamed = read(e).withColumnRenamed(key, key.toLowerCase)
    renamed.write
      .format("delta")
      .mode("overwrite")
      .option("overwriteSchema", "true")
      .partitionBy("Region")
      .save(e.getOutput.silver.asInstanceOf[PathLocation].path)
    read(e).columns should (contain(key.toLowerCase) and not contain key)

    val slice = Seq(Rec(1, "A"), Rec(2, "b"), Rec(4, "d"))
    summaries(Historic)(load(e, slice)) shouldBe
      Seq(metrics(records = 3, inserted = 1, updated = 1, unchanged = 1))
    current(e).filter(_._1 != 3) shouldBe cur(slice: _*)
    read(e).columns should not contain key
  }

  Seq("k", "new_key").foreach { name =>
    test(s"a partition column named $name") {
      val e = entity(deletes = true, partitions = Seq(name))
      def run(records: Rec*) = loadDf(e, frame(records).withColumnRenamed("Region", name))
      run(three: _*)
      run(Rec(1, "A", seq = 200L), Rec(2, "b"), Rec(4, "d", seq = 200L))
      run(Rec(1, "A", "south", 300L))
      read(e)
        .where(col(p("IsCurrent")))
        .select("ID", name)
        .collect()
        .map(r => (r.getInt(0), r.getString(1)))
        .sortBy(_._1) shouldBe Array((1, "south"), (2, "north"), (3, "south"), (4, "north"))
    }
  }

  test("two partition columns, with a key that moves") {
    import spark.implicits._
    val e = entity(deletes = true, partitions = Seq("Region", "Country"))
    def run(rows: (Int, String, String, String)*) =
      summaries(Historic)(
        loadDf(e, rows.toDF("ID", "name", "Region", "Country").withColumn("SeqNr", lit(100L)))
      )
    run(
      (1, "a", "north", "nl"),
      (2, "b", "north", "nl"),
      (3, "c", "south", null),
      (4, "d", "south", "be"),
      (5, "e", "west", "be")
    )

    // Key 1 changes both values, key 3 leaves a null partition.
    run((1, "a", "south", "be"), (2, "b", "north", "nl"), (3, "c", "north", "nl")) shouldBe
      Seq(metrics(records = 3, updated = 2, deleted = 1, unchanged = 1))

    read(e)
      .where(col(p("IsCurrent")))
      .select("ID", "Region", "Country")
      .collect()
      .map(r => (r.getInt(0), r.getString(1), r.getString(2)))
      .sortBy(_._1) shouldBe Array(
      (1, "south", "be"),
      (2, "north", "nl"),
      (3, "north", "nl"),
      // No value of the slice in Region.
      (5, "west", "be")
    )
    // Key 4 shares a partition with the new place of key 1.
    read(e).where(col(p("deleted"))).select("ID").as[Int].collect() shouldBe Array(4)
  }

  Seq(("date", "2024-01-01", "2024-02-02"), ("int", "1", "2")).foreach {
    case (dataType, first, second) =>
      test(s"a key that moves between $dataType partitions") {
        val e = entity(deletes = true)
        def run(records: Rec*) = summaries(Historic)(
          loadDf(e, frame(records).withColumn("Region", col("Region").cast(dataType)))
        )
        run(Rec(1, "a", first), Rec(2, "b", first), Rec(3, "c", null))

        run(Rec(1, "a", second, 200L), Rec(3, "c", second, 200L)) shouldBe
          Seq(metrics(records = 2, updated = 2))

        read(e)
          .where(col(p("IsCurrent")))
          .select(col("ID"), col("Region").cast("string"))
          .collect()
          .map(r => (r.getInt(0), r.getString(1)))
          .sortBy(_._1) shouldBe Array((1, second), (2, first), (3, second))
        read(e).where(col(p("deleted"))).count() shouldBe 0
      }
  }
}
