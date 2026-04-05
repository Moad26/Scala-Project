package com.minietl

import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/**
 * Hadoop Logs ETL Pipeline
 *
 * Parses raw Hadoop log lines, joins with anomaly labels,
 * computes per-job KPIs, and writes enriched Parquet output.
 *
 * Usage:
 *   spark-submit --class com.minietl.EtlJob <jar> [logsPath] [labelsPath] [outputLogs] [outputKpis]
 */
object EtlJob {

  // ── Regex: parse a raw Hadoop log line ──────────────────────────────────────
  // Actual format (with thread name in brackets):
  //   2015-10-17 15:37:28,981 INFO [main] org.apache.hadoop.mapreduce.JobImpl: job_xxx msg
  // The thread group is captured but not projected into the final schema.
  val LOG_PATTERN: String =
    """^(\d{4}-\d{2}-\d{2})\s+(\d{2}:\d{2}:\d{2},\d{3})\s+(\w+)\s+(?:\[.*?\]\s+)?([\w.$]+):\s*(.*)$"""

  // Regex to extract job_id from the message field
  val JOB_ID_PATTERN: String = """(job_\d+_\d+)"""

  def main(args: Array[String]): Unit = {

    // ── Paths passed via SparkSubmitOperator (args) ──────────────────────────
    val logsPath   = if (args.length > 0) args(0) else "/data/input/Hadoop_logs.log"
    val labelsPath = if (args.length > 1) args(1) else "/data/input/abnormal_label.txt"
    val outputLogs = if (args.length > 2) args(2) else "/data/output/logs_enriched"
    val outputKpis = if (args.length > 3) args(3) else "/data/output/kpis_by_job"

    // ── SparkSession ────────────────────────────────────────────────────────
    val spark = SparkSession.builder()
      .appName("HadoopLogsETL")
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    println("=== [1/4] INGESTION ===")
    val rawLogsDf   = ingestLogs(spark, logsPath)
    val rawLabelsDf = ingestLabels(spark, labelsPath)

    println("=== [2/4] NETTOYAGE & PARSING ===")
    val parsedLogsDf = parseAndClean(spark, rawLogsDf)

    println("=== [3/4] TRANSFORMATION & JOINTURE ===")
    val enrichedDf = joinWithLabels(parsedLogsDf, rawLabelsDf)

    println("=== [4/4] KPIs & STOCKAGE ===")
    val kpisDf = computeKpis(enrichedDf)

    storeParquet(enrichedDf, outputLogs)
    storeParquet(kpisDf, outputKpis)

    println("=== ETL terminé avec succès ===")
    enrichedDf.show(10, truncate = false)
    kpisDf.show(20, truncate = false)

    spark.stop()
  }

  // ─────────────────────────────────────────────────────────────────────────────
  // ÉTAPE 1 — INGESTION
  // ─────────────────────────────────────────────────────────────────────────────

  def ingestLogs(spark: SparkSession, path: String): DataFrame = {
    val df = spark.read
      .option("encoding", "UTF-8")
      .text(path)
      .toDF("raw_line")

    println(s"  Logs bruts chargés : ${df.count()} lignes depuis $path")
    df
  }

  def ingestLabels(spark: SparkSession, path: String): DataFrame = {
    val df = spark.read
      .option("sep", "\t")
      .option("header", "false")
      .option("inferSchema", "false")
      .csv(path)
      .toDF("job_id", "label")
      .filter(col("job_id").isNotNull && col("label").isNotNull)
      .withColumn("job_id", trim(col("job_id")))
      .withColumn("label", trim(col("label")))

    println(s"  Labels chargés : ${df.count()} entrées depuis $path")
    df
  }

  // ─────────────────────────────────────────────────────────────────────────────
  // ÉTAPE 2 — NETTOYAGE & PARSING
  // ─────────────────────────────────────────────────────────────────────────────

  def parseAndClean(spark: SparkSession, rawDf: DataFrame): DataFrame = {
    import spark.implicits._

    val logPattern   = LOG_PATTERN
    val jobIdPattern = JOB_ID_PATTERN

    val parsed = rawDf
      // ── Filter empty lines ────────────────────────────────────────────────
      .filter(col("raw_line").isNotNull && length(trim(col("raw_line"))) > 0)

      // ── Apply the main regex ──────────────────────────────────────────────
      .withColumn("_match",    regexp_extract(col("raw_line"), logPattern, 0))
      .withColumn("date",      regexp_extract(col("raw_line"), logPattern, 1))
      .withColumn("time",      regexp_extract(col("raw_line"), logPattern, 2))
      .withColumn("level",     regexp_extract(col("raw_line"), logPattern, 3))
      .withColumn("component", regexp_extract(col("raw_line"), logPattern, 4))
      .withColumn("message",   regexp_extract(col("raw_line"), logPattern, 5))

      // ── Discard lines that did not match the regex ────────────────────────
      .filter(col("_match") =!= lit(""))

      // ── Normalize log level ───────────────────────────────────────────────
      .withColumn("level", upper(trim(col("level"))))

      // ── Extract job_id from the message ───────────────────────────────────
      .withColumn("job_id",
        when(
          regexp_extract(col("message"), jobIdPattern, 1) =!= lit(""),
          regexp_extract(col("message"), jobIdPattern, 1)
        ).otherwise(lit(null).cast(StringType))
      )

      // ── Build a proper timestamp for temporal calculations ────────────────
      .withColumn("timestamp_str", concat(col("date"), lit(" "), col("time")))
      .withColumn("timestamp",
        to_timestamp(col("timestamp_str"), "yyyy-MM-dd HH:mm:ss,SSS")
      )

      // ── Project useful columns only ───────────────────────────────────────
      .select("timestamp", "date", "time", "level", "component",
              "job_id", "message", "raw_line")

      // ── Deduplicate on (timestamp, level, message) ────────────────────────
      .dropDuplicates("timestamp", "level", "message")

    val total    = rawDf.count()
    val retained = parsed.count()
    println(s"  Lignes parsées : $retained / $total " +
            s"(${(retained * 100.0 / total).formatted("%.1f")}% retenus)")
    println("  Distribution des niveaux :")
    parsed.groupBy("level").count().orderBy(desc("count")).show(10)

    parsed
  }

  // ─────────────────────────────────────────────────────────────────────────────
  // ÉTAPE 3 — JOINTURE avec les labels
  // ─────────────────────────────────────────────────────────────────────────────

  def joinWithLabels(logsDf: DataFrame, labelsDf: DataFrame): DataFrame = {
    val enriched = logsDf
      .join(broadcast(labelsDf), Seq("job_id"), "left")
      .withColumn("label",
        when(col("label").isNull, lit("Unknown")).otherwise(col("label"))
      )
      .withColumn("is_abnormal",
        when(col("label") === "Abnormal", lit(1)).otherwise(lit(0))
      )
      .withColumn("severity_score",
        when(col("level") === "FATAL", lit(5))
        .when(col("level") === "ERROR", lit(4))
        .when(col("level") === "WARN",  lit(2))
        .when(col("level") === "INFO",  lit(1))
        .otherwise(lit(0))
      )

    println(s"  Lignes enrichies après jointure : ${enriched.count()}")
    println("  Répartition des labels :")
    enriched.groupBy("label").count().show()

    enriched
  }

  // ─────────────────────────────────────────────────────────────────────────────
  // ÉTAPE 4a — KPIs agrégés par job_id
  // ─────────────────────────────────────────────────────────────────────────────

  def computeKpis(enrichedDf: DataFrame): DataFrame = {
    val kpis = enrichedDf
      .groupBy("job_id", "label", "is_abnormal")
      .agg(
        count("*").as("total_log_lines"),

        count(when(col("level") === "ERROR", 1)).as("error_count"),
        count(when(col("level") === "FATAL", 1)).as("fatal_count"),
        count(when(col("level") === "WARN",  1)).as("warn_count"),
        count(when(col("level") === "INFO",  1)).as("info_count"),

        sum("severity_score").as("total_severity_score"),
        round(avg("severity_score"), 3).as("avg_severity_score"),

        min("timestamp").as("job_start"),
        max("timestamp").as("job_end"),

        countDistinct("component").as("distinct_components"),

        round(
          (count(when(col("level") === "ERROR", 1)) +
           count(when(col("level") === "FATAL", 1))).cast(DoubleType)
          / count("*"),
          4
        ).as("error_ratio")
      )
      .withColumn("duration_seconds",
        unix_timestamp(col("job_end")) - unix_timestamp(col("job_start"))
      )
      .orderBy(desc("total_severity_score"))

    println(s"  KPIs calculés pour ${kpis.count()} jobs distincts")
    kpis
  }

  // ─────────────────────────────────────────────────────────────────────────────
  // ÉTAPE 4b — Écriture Parquet
  // ─────────────────────────────────────────────────────────────────────────────

  def storeParquet(df: DataFrame, outputPath: String): Unit = {
    df.write
      .mode("overwrite")
      .option("compression", "snappy")
      .parquet(outputPath)

    println(s"  Parquet écrit → $outputPath")
  }
}
