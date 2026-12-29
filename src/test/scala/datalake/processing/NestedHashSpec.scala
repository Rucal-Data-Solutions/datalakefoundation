package datalake.processing

import org.apache.spark.sql.types.StructType
import org.scalatest.funsuite.AnyFunSuite
import datalake.metadata._

/** Nested fields that come and go. Open source Delta refuses such a merge, Databricks performs it,
  * so the hashes are compared directly.
  */
class NestedHashSpec extends AnyFunSuite with SparkSessionTest {

  private val autoMerge = "spark.databricks.delta.schema.autoMerge.enabled"

  private lazy val entity: Entity = {
    val settings = new StringMetadataSettings()
    settings.initialize(s"""
    {
      "environment": {
        "name": "DEBUG (NESTED HASH TEST)",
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
        "id": 9700,
        "name": "nested_hash",
        "enabled": true,
        "connection": "test_connection",
        "processtype": "merge",
        "watermark": [],
        "columns": [{ "name": "ID", "fieldroles": ["businesskey"] }],
        "settings": {},
        "transformations": []
      }]
    }""")
    new Metadata(settings, override_env).getEntity(9700)
  }

  private def row(value: String) = s"SELECT 1 AS ID, $value AS s"

  private def schema(value: String): StructType = spark.sql(row(value)).schema

  // The hash of a slice that goes into a table that stores `silver`.
  private def sliceHash(slice: String, silver: String, evolves: Boolean = true): String = {
    val name = s"slice_${System.nanoTime()}.parquet"
    spark.sql(row(slice)).write.parquet(s"${entity.getPaths.bronzepath}/$name")
    val before = spark.conf.get(autoMerge, "false")
    spark.conf.set(autoMerge, evolves.toString)
    try
      new Processing(entity, name).withHashedSource(Some(schema(silver))) { (source, _, _) =>
        source.source_df.select(s"${randomPrefix}SourceHash").head().getString(0)
      }
    finally spark.conf.set(autoMerge, before)
  }

  // The hash a conversion takes of a stored row.
  private def storedHash(silver: String): String = {
    val processing = new Processing(entity, "unused")
    spark
      .sql(row(silver))
      .as("target")
      .select(processing.storedHash(schema(silver), "target"))
      .head()
      .getString(0)
  }

  private def struct(fields: String) = s"named_struct($fields)"

  private val shapes: Seq[(String, String => String)] = Seq(
    "a struct"                 -> (f => struct(f)),
    "a struct in a struct"     -> (f => struct(s"'in', ${struct(f)}")),
    "a struct in an array"     -> (f => s"array(${struct(f)})"),
    "a struct in a map"        -> (f => s"map('k', ${struct(f)})"),
    "a struct in an array map" -> (f => s"map('k', array(${struct(f)}))")
  )

  for ((shape, of) <- shapes) {
    val old    = of("'x', 1, 'y', 2")
    val grown  = of("'x', 1, 'y', 2, 'z', 3")
    val silent = of("'x', 1, 'y', 2, 'z', CAST(NULL AS INT)")

    test(s"a new field with a value in $shape is one change") {
      val first = sliceHash(grown, silver = old)

      first should not be storedHash(old)
      sliceHash(grown, silver = grown) shouldBe first
      storedHash(grown) shouldBe first
    }

    test(s"a new field without a value in $shape leaves no trace") {
      val before = storedHash(old)

      sliceHash(silent, silver = old) shouldBe before
      storedHash(old) shouldBe before
      sliceHash(silent, silver = silent) shouldBe before
      storedHash(silent) shouldBe before
    }

    test(s"a field that the slice lacks in $shape counts only when it holds a value") {
      val slice = of("'z', 3, 'X', 1")

      sliceHash(slice, silver = of("'x', 1, 'y', 2, 'z', 3")) should not be
        storedHash(of("'x', 1, 'y', 2, 'z', 3"))
      sliceHash(slice, silver = of("'x', 1, 'y', CAST(NULL AS INT), 'z', 3")) shouldBe
        storedHash(of("'x', 1, 'y', CAST(NULL AS INT), 'z', 3"))
    }

    test(s"a new field in $shape stays lost without schema evolution") {
      val without = sliceHash(silent, silver = old, evolves = false)

      without shouldBe storedHash(old)
      sliceHash(grown, silver = old, evolves = false) should not be without
    }
  }
}
