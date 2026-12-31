package datalake.processing

import datalake.metadata._
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.Cast
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.functions._
import org.scalatest.funsuite.AnyFunSuite

/** Which rows of a partitioned destination a slice matches. */
class PartitionValuesSpec extends AnyFunSuite with SparkSessionTest {
  private var nextId = 9700

  private case class Row3(
      id: Int,
      name: String,
      region: Option[String],
      country: Option[String] = Some("nl")
  )

  // A strategy needs a Spark session, so it is only touched inside a test.
  private def strategyOf(kind: String): ProcessStrategy =
    if (kind == "merge") Merge else Historic

  private def entity(
      kind: String,
      partitions: Seq[String] = Seq("Region"),
      deleteMissing: Boolean = false
  ): Entity = {
    nextId += 1
    val columns = ("""{ "name": "ID", "fieldroles": ["businesskey"] }""" +:
      partitions.map(p => s"""{ "name": "$p", "fieldroles": ["partition"] }""")).mkString(",")
    val watermark =
      if (deleteMissing)
        """{ "column_name": "SeqNr", "operation": "or", "operation_group": 0,
             "expression": "'${last_value}'" }"""
      else ""
    val settings = new StringMetadataSettings()
    settings.initialize(s"""
    { "environment": { "name": "DEBUG (PARTITION VALUES)", "timezone": "Europe/Amsterdam",
        "root_folder": "${testBasePath.replace("\\", "/")}",
        "raw_path": "/$${connection}/$${entity}", "bronze_path": "/$${connection}/$${entity}",
        "silver_path": "/$${connection}/$${destination}",
        "systemfield_prefix": "$randomPrefix", "output_method": "paths" },
      "connections": [{ "name": "test_connection", "enabled": true, "settings": {} }],
      "entities": [{ "id": $nextId, "name": "partvalues_$nextId", "enabled": true,
        "connection": "test_connection", "processtype": "$kind", "watermark": [$watermark],
        "columns": [$columns],
        "settings": { "delete_missing": $deleteMissing }, "transformations": [] }] }""")
    new Metadata(settings, override_env).getEntity(nextId)
  }

  private def process(e: Entity, s: ProcessStrategy, slice: DataFrame): Unit = {
    Thread.sleep(5)
    val name = s"slice_${e.Id}_${System.nanoTime()}.parquet"
    slice.write.parquet(s"${e.getPaths.bronzepath}/$name")
    new Processing(e, name).Process(s)
    ()
  }

  private def frame(rows: Seq[Row3], regionType: String = "string"): DataFrame = {
    import spark.implicits._
    rows
      .map(r => (r.id, r.name, r.region, r.country))
      .toDF("ID", "name", "Region", "Country")
      .withColumn("Region", col("Region").cast(regionType))
  }

  private def path(e: Entity): String = e.getOutput.silver match {
    case PathLocation(p)  => p
    case TableLocation(t) => fail(s"Expected a path, got table $t")
  }

  private def silver(e: Entity): DataFrame = spark.read.format("delta").load(path(e))

  private def live(e: Entity, kind: String): DataFrame =
    if (kind == "historic") silver(e).where(col(s"${randomPrefix}IsCurrent"))
    else silver(e)

  private def liveRows(e: Entity, kind: String): Map[Int, Long] =
    live(e, kind).groupBy("ID").count().collect().map(r => r.getInt(0) -> r.getLong(1)).toMap

  private def names(e: Entity, kind: String): Map[Int, String] =
    live(e, kind).select("ID", "name").collect().map(r => r.getInt(0) -> r.getString(1)).toMap

  private def withAnsi[T](ansi: Boolean)(body: => T): T = {
    val previous = spark.conf.get("spark.sql.ansi.enabled")
    spark.conf.set("spark.sql.ansi.enabled", ansi.toString)
    try body
    finally spark.conf.set("spark.sql.ansi.enabled", previous)
  }

  private val quotedValue = "no\"rth\\ 'x'"

  for (kind <- Seq("merge", "historic")) {
    def strategy = strategyOf(kind)

    val cases = Seq[(String, Option[String], Option[String])](
      ("a null partition", None, Some("north")),
      ("only null partitions", None, None),
      ("an empty string partition", Some(""), Some("north")),
      ("a quote and a backslash in the partition", Some(quotedValue), Some("north"))
    )

    for ((what, first, second) <- cases) {
      test(s"$kind: a row reloaded unchanged stays one row with $what") {
        val e = entity(kind)
        val rows = Seq(Row3(1, "a", first), Row3(2, "b", second))
        process(e, strategy, frame(rows))
        process(e, strategy, frame(rows))

        liveRows(e, kind) shouldBe Map(1 -> 1L, 2 -> 1L)
        silver(e).count() shouldBe 2L
      }

      test(s"$kind: a changed row replaces the stored one with $what") {
        val e = entity(kind)
        process(e, strategy, frame(Seq(Row3(1, "a", first), Row3(2, "b", second))))
        process(e, strategy, frame(Seq(Row3(1, "changed", first), Row3(2, "b", second))))

        liveRows(e, kind) shouldBe Map(1 -> 1L, 2 -> 1L)
        names(e, kind) shouldBe Map(1 -> "changed", 2 -> "b")
        silver(e).count() shouldBe (if (kind == "historic") 3L else 2L)
      }
    }

    test(s"$kind: several partition columns, each with and without nulls") {
      val e = entity(kind, Seq("Region", "Country"))
      val rows = Seq(
        Row3(1, "a", None, None),
        Row3(2, "b", Some("north"), None),
        Row3(3, "c", None, Some("be")),
        Row3(4, "d", Some("north"), Some("nl"))
      )
      process(e, strategy, frame(rows))
      process(e, strategy, frame(rows))

      liveRows(e, kind) shouldBe (1 to 4).map(_ -> 1L).toMap
      silver(e).count() shouldBe 4L
    }

    test(s"$kind: a partition column with a special character in its name") {
      val e = entity(kind, Seq("Region#1"))
      val rows = frame(Seq(Row3(1, "a", None), Row3(2, "b", Some("north"))))
        .withColumnRenamed("Region", "Region#1")
      process(e, strategy, rows)
      process(e, strategy, rows)

      liveRows(e, kind) shouldBe Map(1 -> 1L, 2 -> 1L)
    }

    test(s"$kind: an empty slice leaves a null partition alone") {
      val e = entity(kind)
      val rows = Seq(Row3(1, "a", None), Row3(2, "b", Some("north")))
      process(e, strategy, frame(rows))
      process(e, strategy, frame(rows).limit(0))

      liveRows(e, kind) shouldBe Map(1 -> 1L, 2 -> 1L)
      silver(e).count() shouldBe 2L
    }

    for {
      (partitionType, first, second) <- Seq(("int", "1", "2"), ("date", "2024-01-05", "2024-02-06"))
    } {
      test(s"$kind: a null and a value in a $partitionType partition") {
        val e = entity(kind)
        val rows = Seq(Row3(1, "a", None), Row3(2, "b", Some(first)), Row3(3, "c", Some(second)))
        process(e, strategy, frame(rows, partitionType))
        process(e, strategy, frame(rows, partitionType))

        liveRows(e, kind) shouldBe Map(1 -> 1L, 2 -> 1L, 3 -> 1L)
        silver(e).count() shouldBe 3L
      }

      // Historic appends the slice as it is and refuses another type, partitioned or not.
      for (ansi <- Seq(true, false) if kind == "merge") {
        test(
          s"$kind: a string slice matches a $partitionType partition, ANSI $ansi",
          RepeatedVariant.when(!ansi && partitionType == "date"): _*
        ) {
          withAnsi(ansi) {
            val e = entity(kind)
            val rows = Seq(Row3(1, "a", None), Row3(2, "b", Some(first)))
            process(e, strategy, frame(rows, partitionType))
            process(e, strategy, frame(rows))

            liveRows(e, kind) shouldBe Map(1 -> 1L, 2 -> 1L)
          }
        }
      }
    }

    for {
      (what, sliceHoldsNull) <- Seq("in" -> true, "not in" -> false)
    } {
      test(s"$kind: delete_missing with the null partition $what the slice") {
        import spark.implicits._
        val e = entity(kind, deleteMissing = true)
        def slice(rows: (Int, Long, Option[String])*): DataFrame =
          rows.toDF("ID", "SeqNr", "Region")

        process(
          e,
          strategy,
          slice((1, 100L, None), (2, 100L, None), (3, 100L, Some("north")))
        )
        val kept =
          if (sliceHoldsNull) Seq((1, 200L, None), (3, 200L, Some("north")))
          else Seq((3, 200L, Some("north")), (4, 200L, Some("north")))
        process(e, strategy, slice(kept: _*))

        val deleted = silver(e)
          .where(col(s"${randomPrefix}deleted"))
          .select("ID")
          .as[Int]
          .collect()
          .toSet
        deleted shouldBe (if (sliceHoldsNull) Set(2) else Set.empty[Int])
        silver(e).where(col("ID") === 2).count() shouldBe 1L
      }
    }
  }

  private def removeDataFile(e: Entity, id: Int): Unit = {
    val name = silver(e).where(col("ID") === id).select(input_file_name()).head().getString(0)
    new java.io.File(new java.net.URI(name)).delete() shouldBe true
    ()
  }

  for (kind <- Seq("merge", "historic")) {
    test(s"$kind: delete_missing limits the slice's partition columns together") {
      import spark.implicits._
      val e = entity(kind, Seq("Region", "Country"), deleteMissing = true)
      def slice(rows: (Int, Long, String, String)*): DataFrame =
        rows.toDF("ID", "SeqNr", "Region", "Country")

      process(
        e,
        strategyOf(kind),
        slice((1, 100L, "north", "nl"), (2, 100L, "north", "nl"), (3, 100L, "west", "nl"))
      )
      process(e, strategyOf(kind), slice((1, 200L, "north", "nl")))

      silver(e)
        .where(col(s"${randomPrefix}deleted"))
        .select("ID")
        .as[Int]
        .collect() shouldBe Array(2)
    }
  }

  test("merge: skips partitions that share one of several partition values") {
    val e = entity("merge", Seq("Region", "Country"))
    val all = Seq(
      Row3(1, "a", Some("north")),
      Row3(2, "b", None),
      Row3(3, "c", Some("west")),
      Row3(4, "d", Some("north"), Some("be"))
    )
    process(e, Merge, frame(all))
    removeDataFile(e, 3)
    removeDataFile(e, 4)

    process(e, Merge, frame(Seq(Row3(1, "changed", Some("north")), Row3(2, "changed", None))))

    silver(e)
      .where(col("Country") === "nl" && (col("Region") === "north" || col("Region").isNull))
      .where(col("name") === "changed")
      .count() shouldBe 2L
  }

  // The data files of a partition the slice does not hold are removed: a merge that reads them
  // fails.
  for {
    (partitionType, first, second) <- Seq(
      ("string", "north", "west"),
      ("int", "1", "2"),
      ("date", "2024-01-05", "2024-02-06")
    )
    (what, slicePartitions) <- Seq(
      "values only" -> Seq(Some(first)),
      "values and null" -> Seq(Some(first), None),
      "null only" -> Seq(None)
    )
  } {
    test(s"merge: skips other partitions, $partitionType partition, $what") {
      val e = entity("merge")
      val all = Seq(Row3(1, "a", Some(first)), Row3(2, "b", None), Row3(3, "c", Some(second)))
      process(e, Merge, frame(all, partitionType))

      removeDataFile(e, 3)

      val rows = slicePartitions.map {
        case Some(_) => Row3(1, "changed", Some(first))
        case None    => Row3(2, "changed", None)
      }
      process(e, Merge, frame(rows, partitionType))

      // The trap works: reading everything hits the removed file.
      an[Exception] should be thrownBy silver(e).collect()
      val expected = slicePartitions.map(p => if (p.isDefined) 1 else 2).toSet
      silver(e)
        .where(col("Region").isNull || col("Region") === lit(first).cast(partitionType))
        .where(col("name") === "changed")
        .count() shouldBe expected.size.toLong
    }
  }

  for (holdsNull <- Seq(true, false)) {
    test(s"historic: skips other partitions, null in the slice $holdsNull") {
      val e = entity("historic")
      val all = Seq(Row3(1, "a", Some("north")), Row3(2, "b", None), Row3(3, "c", Some("west")))
      process(e, Historic, frame(all))
      removeDataFile(e, 3)

      val rows = Row3(1, "changed", Some("north")) +:
        (if (holdsNull) Seq(Row3(2, "changed", None)) else Nil)
      process(e, Historic, frame(rows))

      // The trap works: reading everything hits the removed file.
      an[Exception] should be thrownBy silver(e).collect()
      silver(e)
        .where(col("Region").isNull || col("Region") === "north")
        .where(col("name") === "changed" && col(s"${randomPrefix}IsCurrent"))
        .count() shouldBe rows.size.toLong
    }
  }

  for {
    (partitionType, stored, other) <- Seq(
      ("string", "north", "west"),
      ("int", "1", "2"),
      ("date", "2024-01-05", "2024-02-06")
    )
    (what, values, holdsNull, expected) <- Seq(
      ("values only", Seq(stored), false, 1L),
      ("values and null", Seq(stored), true, 2L),
      ("null only", Seq.empty[String], true, 1L)
    )
  } {
    for (ansi <- Seq(true, false)) {
      test(
        s"the condition is a partition filter, $partitionType partition, $what, ANSI $ansi",
        RepeatedVariant.when(!ansi && !(partitionType == "date" && what == "values and null")): _*
      ) {
        withAnsi(ansi) {
          val e = entity("merge")
          val all = Seq(Row3(1, "a", Some(stored)), Row3(2, "b", None), Row3(3, "c", Some(other)))
          process(e, Merge, frame(all, partitionType))

          val condition = PartitionCondition(
            Seq(PartitionValues("Region", values, holdsNull)),
            silver(e).schema
          )
          val read = silver(e).as("target").where(condition.get)
          read.count() shouldBe expected
          val rows = read.select("ID")
          rows.collect()

          val scan = rows.queryExecution.executedPlan
            .collectLeaves()
            .collectFirst { case s: FileSourceScanExec => s }
            .get
          scan.partitionFilters should not be empty
          scan.partitionFilters.flatMap(_.collect { case c: Cast => c }) shouldBe empty
          scan.metrics("numFiles").value shouldBe expected
        }
      }
    }
  }

  test("no condition without partition values") {
    val schema = frame(Nil).schema
    PartitionCondition(Nil, schema) shouldBe None
    PartitionCondition(Seq(PartitionValues("Region", Nil, holdsNull = false)), schema) shouldBe None
  }

  // As text "07" and 7 differ, the value has to take the type of the destination.
  test("merge: a slice holding 07 matches the int partition 7, ANSI false") {
    withAnsi(ansi = false) {
      val e = entity("merge")
      process(e, Merge, frame(Seq(Row3(1, "a", Some("7"))), "int"))
      process(e, Merge, frame(Seq(Row3(1, "changed", Some("07")))))

      liveRows(e, "merge") shouldBe Map(1 -> 1L)
      names(e, "merge") shouldBe Map(1 -> "changed")
    }
  }

  for (name <- Seq("Region.code", "Region`code")) {
    test(s"the condition quotes the column name $name") {
      import spark.implicits._
      val rows = Seq(Some("north"), None, Some("west")).toDF(name)
      val condition =
        PartitionCondition(Seq(PartitionValues(name, Seq("north"), holdsNull = true)), rows.schema)

      rows.as("target").where(condition.get).count() shouldBe 2L
    }
  }

  test("partition_columns reads 0.0 for a slice with -0.0") {
    import spark.implicits._
    val e = entity("merge")
    val name = s"slice_${e.Id}_${System.nanoTime()}.parquet"
    Seq((1, -0.0)).toDF("ID", "Region").write.parquet(s"${e.getPaths.bronzepath}/$name")

    val source = new Processing(e, name).getSource
    try source.partition_columns shouldBe Some(List(("Region", "\"0.0\"")))
    finally {
      source.source_df.unpersist()
      ()
    }
  }
}
