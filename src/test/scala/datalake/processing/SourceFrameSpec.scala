package datalake.processing

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.functions._
import org.apache.spark.sql.util.QueryExecutionListener
import org.scalatest.funsuite.AnyFunSuite
import datalake.metadata._

/** What strategies outside the core see: `applyTransforms` and `getSource`. */
class SourceFrameSpec extends AnyFunSuite with SparkSessionTest {

  private def entity(
      id: Int,
      processtype: String = "merge",
      columns: String = """
          { "name": "ID", "fieldroles": ["businesskey"] },
          { "name": "", "newname": "counted", "expression": "count_evaluation(ID)" }"""
  ): Entity = {
    val settings = new StringMetadataSettings()
    settings.initialize(s"""
    {
      "environment": {
        "name": "DEBUG (SOURCE FRAME TEST)",
        "timezone": "Europe/Amsterdam",
        "root_folder": "${testBasePath.replace("\\", "/")}",
        "raw_path": "/$${connection}/$${entity}",
        "bronze_path": "/$${connection}/$${entity}",
        "silver_path": "/$${connection}/$${destination}",
        "systemfield_prefix": "${randomPrefix}",
        "output_method": "paths"
      },
      "connections": [{ "name": "test_connection", "enabled": true, "settings": {} }],
      "entities": [{
        "id": $id,
        "name": "source_frame_$id",
        "enabled": true,
        "connection": "test_connection",
        "processtype": "$processtype",
        "watermark": [],
        "columns": [$columns],
        "settings": {},
        "transformations": []
      }]
    }""")
    new Metadata(settings, override_env).getEntity(id)
  }

  private lazy val evaluations = spark.sparkContext.longAccumulator("evaluations")

  private def bronze(e: Entity, query: String): String = {
    val counter = evaluations
    spark.udf.register("count_evaluation", (i: Int) => { counter.add(1); i })
    val name = s"slice_${e.Id}_${System.nanoTime()}.parquet"
    spark.sql(query).write.parquet(s"${e.getPaths.bronzepath}/$name")
    name
  }

  private val rows =
    "SELECT 1 AS ID, 'a' AS name, CAST(0 AS DECIMAL(38,18)) AS price UNION ALL " +
      "SELECT 2, NULL, CAST(1 AS DECIMAL(38,18))"

  private def released(columns: String*) =
    sha2(concat_ws("", columns.map(c => col(c).cast("string")): _*), 256)

  private def oldHashes(df: DataFrame): Unit = {
    val hash = s"${randomPrefix}SourceHash"
    df.columns.filter(_.startsWith("__")) shouldBe empty
    df.where(col(hash) =!= released("ID", "name", "price", "counted")).count() shouldBe 0
    df.count() shouldBe 2
  }

  test("applyTransforms and getSource give the released hash and no helper columns") {
    for (mode <- Seq("true", "false")) {
      val before = spark.conf.get("spark.sql.ansi.enabled")
      spark.conf.set("spark.sql.ansi.enabled", mode)
      try {
        val e          = entity(9500)
        val name       = bronze(e, rows)
        val processing = new Processing(e, name)

        val transformed = processing.applyTransforms(
          spark.read.parquet(s"${e.getPaths.bronzepath}/$name"),
          name,
          skipCache = true
        )
        val source = processing.getSource.source_df

        oldHashes(transformed)
        oldHashes(source)
        source.columns.toSeq shouldBe transformed.columns.toSeq
        source.unpersist()
      } finally spark.conf.set("spark.sql.ansi.enabled", before)
    }
  }

  // Delta caches its own snapshots, only frames built from a slice count here.
  private def cachedSlices: Set[Int] =
    spark.sparkContext.getPersistentRDDs.collect {
      case (id, rdd) if !rdd.name.startsWith("Delta Table State") => id
    }.toSet

  private def strategy(run: (Processing, SparkSession) => Unit): ProcessStrategy =
    new ProcessStrategy {
      def Process(p: Processing)(implicit s: SparkSession) = {
        run(p, s)
        None
      }
    }

  private def silver(e: Entity): DataFrame =
    spark.read.format("delta").load(e.getOutput.silver.asInstanceOf[PathLocation].path)

  private def core(name: String): ProcessStrategy = {
    spark
    name match {
      case "full"     => Full
      case "merge"    => Merge
      case "historic" => Historic
    }
  }

  test("unpersisting the frame of getSource releases the cache") {
    val e      = entity(9510)
    val before = cachedSlices

    val source = new Processing(e, bronze(e, rows)).getSource.source_df
    source.count() shouldBe 2
    source.storageLevel.useMemory shouldBe true
    (cachedSlices -- before) should not be empty

    source.unpersist()
    cachedSlices -- before shouldBe empty
  }

  test("a run computes the source once and releases the cache") {
    for ((processtype, id) <- Seq("full" -> 9520, "merge" -> 9521, "historic" -> 9522)) {
      val e = entity(id, processtype)
      // The first run and the runs after it.
      for (run <- Seq("first", "second")) {
        val name   = bronze(e, rows)
        val before = cachedSlices
        evaluations.reset()

        new Processing(e, name).Process(core(processtype))

        withClue(s"$processtype, $run run: ") {
          evaluations.value shouldBe 2
          cachedSlices -- before shouldBe empty
        }
      }
    }
  }

  test("only the runs that compare hashes compute the legacy forms") {
    val seen = java.util.Collections.synchronizedList(new java.util.ArrayList[String]())
    val listener = new QueryExecutionListener {
      def onSuccess(f: String, qe: QueryExecution, nanos: Long): Unit =
        qe.withCachedData.foreach {
          case cached: InMemoryRelation => cached.output.foreach(a => seen.add(a.name))
          case _                        =>
        }
      def onFailure(f: String, qe: QueryExecution, error: Exception): Unit = ()
    }
    def legacyColumns(body: => Unit): Boolean = {
      seen.clear()
      spark.listenerManager.register(listener)
      try {
        body
        Thread.sleep(3000) // the listener runs asynchronously
      } finally spark.listenerManager.unregister(listener)
      val names = seen.toArray.map(_.toString)
      names should contain(s"${randomPrefix}SourceHash")
      names.exists(_.startsWith("__dlf_legacy_hash"))
    }

    for ((processtype, id) <- Seq("full" -> 9530, "merge" -> 9531, "historic" -> 9532)) {
      val e = entity(id, processtype)
      withClue(s"$processtype, first run: ") {
        legacyColumns(new Processing(e, bronze(e, rows)).Process(core(processtype))) shouldBe false
      }
      withClue(s"$processtype, second run: ") {
        legacyColumns(new Processing(e, bronze(e, rows)).Process(core(processtype))) shouldBe
          (processtype != "full")
      }
    }
  }

  test("a custom strategy can use getSource before or after a core strategy") {
    val cases = for {
      processtype <- Seq("full", "merge", "historic")
      publicFirst <- Seq(true, false)
    } yield (processtype, publicFirst)

    for (((processtype, publicFirst), i) <- cases.zipWithIndex) {
      val e = entity(9540 + i, processtype)
      new Processing(e, bronze(e, rows)).Process(core(processtype))
      val before = cachedSlices

      val processing = new Processing(e, bronze(e, rows.replace("'a'", "'changed'")))
      val inner      = core(processtype)
      processing.Process(strategy { (p, s) =>
        if (publicFirst) oldHashes(p.getSource.source_df)
        inner.Process(p)(s)
        oldHashes(p.getSource.source_df)
      })

      withClue(s"$processtype, getSource first: $publicFirst: ") {
        cachedSlices -- before shouldBe empty
        val result = silver(e)
        result.columns.filter(_.startsWith("__")) shouldBe empty
        val hash = s"${randomPrefix}SourceHash"
        result.where(!col(hash).startsWith("x1:")).count() shouldBe 0
        result.where(col("name") === "changed").count() shouldBe 1
        result.count() shouldBe (if (processtype == "historic") 3 else 2)
      }
    }
  }

  test("a core strategy run without Process leaves nothing behind after getSource") {
    val e = entity(9550)
    new Processing(e, bronze(e, rows)).Process(core("merge"))
    val before     = cachedSlices
    val processing = new Processing(e, bronze(e, rows))

    core("merge").Process(processing)(spark)
    val source = processing.getSource.source_df
    oldHashes(source)
    source.unpersist()

    cachedSlices -- before shouldBe empty
  }

  test("a core strategy leaves the cache that getSource handed out in place") {
    val e     = entity(9551)
    val query = rows.replace("AS price", s"AS price, 'given' AS `${randomPrefix}SourceHash`")
      .replace("SELECT 2, NULL, CAST(1 AS DECIMAL(38,18))",
        "SELECT 2, NULL, CAST(1 AS DECIMAL(38,18)), 'given'")
    new Processing(e, bronze(e, query)).Process(core("merge"))
    val before     = cachedSlices
    val processing = new Processing(e, bronze(e, query))

    // The source delivers the hash, so both sources are the same cached data.
    val source = processing.getSource.source_df
    core("merge").Process(processing)(spark)
    source.storageLevel.useMemory shouldBe true
    source.unpersist()

    cachedSlices -- before shouldBe empty
  }

  test("a slice without columns to hash loads as in released versions") {
    val e = entity(9560, columns = "")
    val query = s"SELECT 'given.parquet' AS `${randomPrefix}source_filename`"
    val hash  = s"${randomPrefix}SourceHash"
    val empty = java.security.MessageDigest
      .getInstance("SHA-256")
      .digest(Array.emptyByteArray)
      .map("%02x".format(_))
      .mkString

    val released = new Processing(e, bronze(e, query)).getSource.source_df
    released.select(hash).head().getString(0) shouldBe empty
    released.unpersist()

    new Processing(e, bronze(e, query)).Process(core("merge"))
    new Processing(e, bronze(e, query)).Process(core("merge"))

    silver(e).count() shouldBe 1
    silver(e).select(hash).head().getString(0) should startWith("x1:")
  }

  test("source columns with the names of helper columns are loaded as they are") {
    val e = entity(9502)
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
    try {
      val query = "SELECT 1 AS ID, 'a' AS `__dlf_legacy_hash_0`, 'b' AS `__dlf_split.codegen`, " +
        "CAST(0 AS DECIMAL(38,18)) AS price"
      new Processing(e, bronze(e, query)).Process(Merge)
      new Processing(e, bronze(e, query.replace("'a'", "'c'"))).Process(Merge)

      val result = spark.read
        .format("delta")
        .load(e.getOutput.silver.asInstanceOf[PathLocation].path)
      result.columns.filter(_.startsWith("__")).sorted.toSeq shouldBe
        Seq("__dlf_legacy_hash_0", "__dlf_splitcodegen")
      result.select("__dlf_legacy_hash_0", "__dlf_splitcodegen").collect().map(_.toString) shouldBe
        Array("[c,b]")
    } finally spark.conf.unset("spark.databricks.delta.schema.autoMerge.enabled")
  }
}
