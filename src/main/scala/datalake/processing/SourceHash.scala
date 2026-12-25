package datalake.processing

import java.util.Locale

import org.apache.spark.sql.{Column, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/** The `SourceHash` of a row: the current format, the legacy format and how a stored value is
  * compared with both.
  *
  * The current hash is `x1:` followed by 16 hex digits of `xxhash64` over the lower-cased name and
  * the canonical value of every column that is not null, in name order. A legacy hash is 64 hex
  * digits, so it can never carry the prefix.
  */
private[processing] object SourceHash {

  val Prefix: String = "x1:"

  // Without these the text of a nested value follows the session time zone and drops nulls and
  // microseconds.
  private val jsonOptions = Map(
    "ignoreNullFields"   -> "false",
    "timeZone"           -> "UTC",
    "timestampFormat"    -> "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
    "timestampNTZFormat" -> "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"
  )

  // Below this value ANSI off prints a decimal in scientific notation.
  private val ScientificBelow = new java.math.BigDecimal("0.000001")

  // The largest scale at which every non-zero decimal is at least ScientificBelow.
  private val PlainScale = 6

  def current(schema: StructType, columns: Seq[String]): Column = {
    val types = dataTypes(schema)
    val inputs = columns
      .sortBy(name => (name.toLowerCase(Locale.ROOT), name))
      .zipWithIndex
      .flatMap { case (name, index) =>
        val value  = column(name)
        val filled = if (index == 0) splittingCodegen(value.isNotNull) else value.isNotNull
        // Null inputs do not move the hash, so a column without a value leaves no trace.
        Seq(
          when(filled, lit(name.toLowerCase(Locale.ROOT))),
          canonical(value, types(name))
        )
      }
    val hashed = if (inputs.isEmpty) Seq(lit(null).cast(StringType)) else inputs

    concat(lit(Prefix), lpad(lower(hex(xxhash64(hashed: _*))), 16, "0"))
  }

  /** The hash of the released versions. It follows the ANSI mode of the session. */
  def legacy(columns: Seq[String]): Column =
    digest(columns.map(name => column(name).cast(StringType)))

  /** Every form a stored legacy hash can have, independent of the ANSI mode it was written in.
    * The first one is [[legacy]], the form of this session.
    *
    * The two forms only differ for decimals with a scale above 6: ANSI on prints small values
    * plain, ANSI off in scientific notation. With ANSI on, small decimals inside a struct, array or
    * map are only recognised in the plain form.
    */
  def legacyForms(schema: StructType, columns: Seq[String]): Seq[Column] = {
    val types = dataTypes(schema)
    if (!columns.exists(name => hasSmallDecimal(types(name)))) Seq(legacy(columns))
    else {
      val other =
        if (SparkSession.active.conf.get("spark.sql.ansi.enabled").toBoolean)
          digest(columns.map(name => scientific(column(name), types(name))))
        else
          digest(columns.map(name => column(name).try_cast(StringType)))
      Seq(legacy(columns), other)
    }
  }

  /** True when the stored hash belongs to the same row content. Null matches nothing. */
  def unchanged(stored: Column, current: Column, legacy: Seq[Column]): Column =
    legacy.foldLeft(stored === current)((condition, form) => condition || stored === form)

  /** True when the stored hash differs from every form. Null matches nothing. */
  def changed(stored: Column, current: Column, legacy: Seq[Column]): Column =
    legacy.foldLeft(stored =!= current)((condition, form) => condition && stored =!= form)

  // Returns the condition unchanged. Whole-stage codegen would put all hashes of a projection in
  // one method that is too large for the JIT, which more than doubles the cost. A higher-order
  // function cannot be part of it, so one anywhere in the projection makes Spark split the code
  // into methods, without a session setting.
  private def splittingCodegen(condition: Column): Column =
    exists(array(condition), element => element)

  private def digest(values: Seq[Column]): Column = sha2(concat_ws("", values: _*), 256)

  private def column(name: String): Column = col(s"`${name.replace("`", "``")}`")

  private def dataTypes(schema: StructType): Map[String, DataType] =
    schema.fields.map(field => field.name -> field.dataType).toMap

  private def canonical(value: Column, dataType: DataType): Column =
    dataType match {
      case ByteType | ShortType | IntegerType | LongType => value.cast(LongType)
      case decimal: DecimalType => value.cast(DecimalType(38, decimal.scale))
      case _: ArrayType | _: StructType | _: MapType | VariantType =>
        to_json(value, jsonOptions)
      // A collation such as UTF8_LCASE would hide a change in case.
      case text: StringType if text != StringType => collate(value, "UTF8_BINARY")
      case StringType | BooleanType | FloatType | DoubleType | BinaryType | DateType |
          TimestampType | TimestampNTZType | CalendarIntervalType | NullType |
          _: YearMonthIntervalType | _: DayTimeIntervalType =>
        value
      case _ => value.try_cast(StringType)
    }

  private def hasSmallDecimal(dataType: DataType): Boolean =
    dataType match {
      case decimal: DecimalType  => decimal.scale > PlainScale
      case array: ArrayType      => hasSmallDecimal(array.elementType)
      case map: MapType          => hasSmallDecimal(map.keyType) || hasSmallDecimal(map.valueType)
      case struct: StructType    => struct.fields.exists(f => hasSmallDecimal(f.dataType))
      case _                     => false
    }

  // The text ANSI off gives a value, built while ANSI is on. Java writes a decimal below 1e-6 as
  // its digits with one before the point, followed by the exponent.
  private def scientific(value: Column, dataType: DataType): Column = {
    val plain = value.try_cast(StringType)
    dataType match {
      case decimal: DecimalType if decimal.scale > PlainScale =>
        val digits = regexp_replace(plain, "^-?0?\\.?0*", "")
        val count  = length(digits)
        val small = when(value === 0, lit(s"0E-${decimal.scale}")).otherwise(
          concat(
            when(value < 0, lit("-")).otherwise(lit("")),
            substring(digits, 1, 1),
            when(count > 1, concat(lit("."), digits.substr(lit(2), count))).otherwise(lit("")),
            lit("E-"),
            (lit(decimal.scale) - count + 1).cast(StringType)
          )
        )
        when(abs(value) < lit(ScientificBelow), small).otherwise(plain)
      case _ => plain
    }
  }
}
