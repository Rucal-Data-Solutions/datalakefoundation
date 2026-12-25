package datalake.processing

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.types.StructType
import org.scalatest.funsuite.AnyFunSuite
import datalake.metadata._

/** The assignments themselves: the local Delta refuses nested additions, so no merge outcome can
  * show how they are handled.
  */
class MergeAssignmentsSpec extends AnyFunSuite with SparkSessionTest {

  private val autoMerge = "spark.databricks.delta.schema.autoMerge.enabled"

  private def assignments(enabled: Boolean, source: String, target: String) = {
    spark.conf.set(autoMerge, enabled.toString)
    try {
      val df = spark.sql(source)
      (df, Merge.mergeAssignments(df, StructType.fromDDL(target), "source")(spark))
    } finally spark.conf.unset(autoMerge)
  }

  // Keys in order, each with the value its expression takes from the source row.
  private def evaluated(df: DataFrame, set: Map[String, Column]): Seq[(String, String)] = {
    val values = df.as("source").select(set.values.toSeq: _*).head()
    set.keys.toSeq.zipWithIndex.map { case (key, i) => key -> String.valueOf(values.get(i)) }
  }

  private val source = "SELECT named_struct('x', 9, 'z', 7) AS s"
  private val target = "s STRUCT<x: INT, y: INT>"

  test("with autoMerge a struct is assigned per field, also fields the target lacks") {
    val (df, result) = assignments(enabled = true, source, target)

    evaluated(df, result.update) shouldBe Seq("`s`.`x`" -> "9", "`s`.`z`" -> "7")
    evaluated(df, result.insert) shouldBe Seq("`s`" -> "[9,7]")
  }

  test("new fields are assigned at every depth, in the order of the source") {
    val (df, result) = assignments(
      enabled = true,
      "SELECT named_struct('b', 1, 'N', named_struct('d', 2, 'C', 3, 'e', 4), 'a', 5) AS S",
      "s STRUCT<n: STRUCT<c: INT, k: INT>>"
    )

    // Fields of the target first and by its names, then the new ones as the source has them.
    evaluated(df, result.update) shouldBe Seq(
      "`s`.`n`.`c`" -> "3",
      "`s`.`n`.`d`" -> "2",
      "`s`.`n`.`e`" -> "4",
      "`s`.`b`"     -> "1",
      "`s`.`a`"     -> "5"
    )
  }

  test("field names with dots and backticks are quoted") {
    val (df, result) = assignments(
      enabled = true,
      "SELECT named_struct('a.b', 1, 'c`d', 2) AS s",
      "s STRUCT<`a.b`: INT>"
    )

    evaluated(df, result.update) shouldBe Seq("`s`.`a.b`" -> "1", "`s`.`c``d`" -> "2")
  }

  test("arrays and maps of structs are assigned as a whole") {
    val (_, result) = assignments(
      enabled = true,
      "SELECT array(named_struct('x', 1, 'z', 2)) AS a, map('k', named_struct('z', 1)) AS m",
      "a ARRAY<STRUCT<x: INT, y: INT>>, m MAP<STRING, STRUCT<y: INT>>"
    )

    result.update.keys.toSeq shouldBe Seq("`a`", "`m`")
  }

  test("without autoMerge a struct is assigned as a whole") {
    val (df, result) = assignments(enabled = false, source, target)

    evaluated(df, result.update) shouldBe Seq("`s`" -> "[9,7]")
    evaluated(df, result.insert) shouldBe Seq("`s`" -> "[9,7]")
  }
}
