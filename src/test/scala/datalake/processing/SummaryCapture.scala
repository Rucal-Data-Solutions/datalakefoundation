package datalake.processing

import org.apache.logging.log4j.{ Level, LogManager }
import org.apache.logging.log4j.core.{ LogEvent, LoggerContext }
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.{ LoggerConfig, Property }
import org.json4s.{ JInt, JObject }
import org.json4s.jackson.JsonMethods._

/** Reads what a strategy really logs. */
trait SummaryCapture {

  /** The metrics of the summaries, and the warnings. Listens through a logger config of its own,
    * and removes it again.
    */
  protected def logged(strategy: ProcessStrategy)(
      body: => Unit
  ): (Seq[Map[String, Long]], Seq[String]) = captured(strategy, Level.WARN)(body)

  /** The info messages of the strategy. */
  protected def messages(strategy: ProcessStrategy)(body: => Unit): Seq[String] =
    captured(strategy, Level.INFO)(body)._2

  private def captured(strategy: ProcessStrategy, level: Level)(
      body: => Unit
  ): (Seq[Map[String, Long]], Seq[String]) = {
    val data     = new java.util.concurrent.ConcurrentLinkedQueue[String]()
    val warnings = new java.util.concurrent.ConcurrentLinkedQueue[String]()
    val appender =
      new AbstractAppender("CapturedLog", null, null, true, Property.EMPTY_ARRAY) {
        override def append(event: LogEvent): Unit = {
          if (event.getContextData.getValue[String]("data_type") == "ProcessingSummary")
            data.add(event.getContextData.getValue[String]("data"))
          if (event.getLevel == level)
            warnings.add(event.getMessage.getFormattedMessage)
          ()
        }
      }
    val name    = LogManager.getLogger(strategy.getClass).getName
    val context = LoggerContext.getContext(false)
    val config  = context.getConfiguration
    require(config.getLoggerConfig(name).getName != name, s"$name has a logger config already")
    val own = new LoggerConfig(name, Level.INFO, true)
    appender.start()
    own.addAppender(appender, null, null)
    config.addLogger(name, own)
    context.updateLoggers()
    try body
    finally {
      config.removeLogger(name)
      context.updateLoggers()
      appender.stop()
    }
    val metrics = data.toArray(Array.empty[String]).toSeq.map { json =>
      val JObject(fields) = parse(json): @unchecked
      fields.collect {
        case (key, JInt(value)) if key != "duration_ms" => key -> value.toLong
      }.toMap
    }
    (metrics, warnings.toArray(Array.empty[String]).toSeq)
  }

  protected def summaries(strategy: ProcessStrategy)(body: => Unit): Seq[Map[String, Long]] =
    logged(strategy)(body)._1

  protected def warnings(strategy: ProcessStrategy)(body: => Unit): Seq[String] =
    logged(strategy)(body)._2

  protected def metrics(
      records: Long,
      inserted: Long = 0,
      updated: Long = 0,
      deleted: Long = 0,
      unchanged: Long = 0
  ): Map[String, Long] =
    Map(
      "records_in_slice" -> records,
      "inserted"         -> inserted,
      "updated"          -> updated,
      "deleted"          -> deleted,
      "unchanged"        -> unchanged,
      "touched"          -> 0L
    )
}
