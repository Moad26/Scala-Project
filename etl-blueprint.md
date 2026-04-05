## 1. Stratégie de traitement

Le format brut des logs Hadoop (Loghub) ressemble à ceci :

```
2015-10-17 15:37:28,981 INFO org.apache.hadoop.mapreduce.v2.app.job.impl.JobImpl: job_1444978489234_0001 Transition from NEW to INITED
```

La stratégie en 4 étapes :

**Parsing** → une regex unique découpe chaque ligne en `date / time / level / component / raw_message`. Ensuite une seconde regex extrait le `job_id` (pattern `job_\d+_\d+`) depuis `raw_message`. Les lignes qui ne matchent pas sont filtrées.

**Jointure** → les logs parsés (avec `job_id`) sont joints en `left join` sur le DataFrame des labels (`abnormal_label.txt`). Un `left join` permet de conserver les logs sans label associé (marqués `Unknown`).

**KPIs** → on agrège par `(job_id, label)` pour calculer des indicateurs de santé : volume total de logs, nombre d'erreurs, durée de span temporel, score de sévérité.

**Stockage** → deux sorties Parquet : les logs enrichis complets, et la table KPIs agrégée (plus légère pour la visualisation).

---

## 2. `EtlJob.scala` — code complet

```scala
import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object EtlJob {

  // ─── Regex : parse une ligne de log Hadoop brute ───────────────────────────
  // Format attendu :
  //   2015-10-17 15:37:28,981 INFO org.apache.hadoop.mapreduce.JobImpl: job_xxx msg
  val LOG_PATTERN: String =
    """^(\d{4}-\d{2}-\d{2})\s+(\d{2}:\d{2}:\d{2},\d{3})\s+(\w+)\s+([\w.$]+):\s*(.*)$"""

  // Regex pour extraire le job_id depuis le champ message
  val JOB_ID_PATTERN: String = """(job_\d+_\d+)"""

  def main(args: Array[String]): Unit = {

    // ── Chemins passés via SparkSubmitOperator (args) ─────────────────────────
    val logsPath   = if (args.length > 0) args(0) else "/data/input/Hadoop_logs.log"
    val labelsPath = if (args.length > 1) args(1) else "/data/input/abnormal_label.txt"
    val outputLogs = if (args.length > 2) args(2) else "/data/output/logs_enriched"
    val outputKpis = if (args.length > 3) args(3) else "/data/output/kpis_by_job"

    // ── SparkSession ──────────────────────────────────────────────────────────
    val spark = SparkSession.builder()
      .appName("HadoopLogsETL")
      .config("spark.sql.shuffle.partitions", "8")   // raisonnable pour un cluster léger
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    println("=== [1/4] INGESTION ===")
    val rawLogsDf    = ingestLogs(spark, logsPath)
    val rawLabelsDf  = ingestLabels(spark, labelsPath)

    println("=== [2/4] NETTOYAGE & PARSING ===")
    val parsedLogsDf = parseAndClean(spark, rawLogsDf)

    println("=== [3/4] TRANSFORMATION & JOINTURE ===")
    val enrichedDf   = joinWithLabels(parsedLogsDf, rawLabelsDf)

    println("=== [4/4] KPIs & STOCKAGE ===")
    val kpisDf       = computeKpis(enrichedDf)

    storeParquet(enrichedDf, outputLogs)
    storeParquet(kpisDf,     outputKpis)

    println("=== ETL terminé avec succès ===")
    enrichedDf.show(10, truncate = false)
    kpisDf.show(20, truncate = false)

    spark.stop()
  }

  // ─────────────────────────────────────────────────────────────────────────────
  // ÉTAPE 1 — INGESTION
  // ─────────────────────────────────────────────────────────────────────────────

  def ingestLogs(spark: SparkSession, path: String): DataFrame = {
    // Lecture ligne par ligne : chaque ligne = une colonne "value"
    val df = spark.read
      .option("encoding", "UTF-8")
      .text(path)
      .toDF("raw_line")

    println(s"  Logs bruts chargés : ${df.count()} lignes depuis $path")
    df
  }

  def ingestLabels(spark: SparkSession, path: String): DataFrame = {
    // abnormal_label.txt : séparateur espace ou tabulation, pas d'en-tête
    //   job_1444978489234_0001\tNormal
    //   job_1444978489234_0002\tAbnormal
    val df = spark.read
      .option("sep", "\t")          // essaie tabulation d'abord
      .option("header", "false")
      .option("inferSchema", "false")
      .csv(path)
      .toDF("job_id", "label")
      .filter(col("job_id").isNotNull && col("label").isNotNull)
      .withColumn("job_id", trim(col("job_id")))
      .withColumn("label",  trim(col("label")))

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
      // ── Filtre les lignes vides ──────────────────────────────────────────────
      .filter(col("raw_line").isNotNull && length(trim(col("raw_line"))) > 0)

      // ── Application de la regex principale ──────────────────────────────────
      .withColumn("_match",    regexp_extract(col("raw_line"), logPattern, 0))
      .withColumn("date",      regexp_extract(col("raw_line"), logPattern, 1))
      .withColumn("time",      regexp_extract(col("raw_line"), logPattern, 2))
      .withColumn("level",     regexp_extract(col("raw_line"), logPattern, 3))
      .withColumn("component", regexp_extract(col("raw_line"), logPattern, 4))
      .withColumn("message",   regexp_extract(col("raw_line"), logPattern, 5))

      // ── Filtre les lignes mal formées (regex n'a pas matché) ─────────────────
      .filter(col("_match") =!= lit(""))

      // ── Nettoyage du niveau de log ───────────────────────────────────────────
      .withColumn("level", upper(trim(col("level"))))

      // ── Extraction du job_id depuis le message ───────────────────────────────
      .withColumn("job_id",
        when(
          regexp_extract(col("message"), jobIdPattern, 1) =!= lit(""),
          regexp_extract(col("message"), jobIdPattern, 1)
        ).otherwise(lit(null).cast(StringType))
      )

      // ── Conversion timestamp pour calculs temporels ──────────────────────────
      .withColumn("timestamp_str", concat(col("date"), lit(" "), col("time")))
      .withColumn("timestamp",
        to_timestamp(col("timestamp_str"), "yyyy-MM-dd HH:mm:ss,SSS")
      )

      // ── Colonnes utiles uniquement ───────────────────────────────────────────
      .select("timestamp", "date", "time", "level", "component",
              "job_id", "message", "raw_line")

      // ── Dédoublonnage sur (timestamp, level, message) ────────────────────────
      .dropDuplicates("timestamp", "level", "message")

    val total    = rawDf.count()
    val retained = parsed.count()
    println(s"  Lignes parsées : $retained / $total (${((retained * 100.0) / total).formatted("%.1f")}% retenus)")
    println(s"  Distribution des niveaux :")
    parsed.groupBy("level").count().orderBy(desc("count")).show(10)

    parsed
  }

  // ─────────────────────────────────────────────────────────────────────────────
  // ÉTAPE 3 — JOINTURE avec les labels
  // ─────────────────────────────────────────────────────────────────────────────

  def joinWithLabels(logsDf: DataFrame, labelsDf: DataFrame): DataFrame = {

    // LEFT JOIN : on garde TOUS les logs, même ceux sans job_id connu
    val enriched = logsDf
      .join(broadcast(labelsDf), Seq("job_id"), "left")  // broadcast: labelsDf est petit
      .withColumn("label",
        when(col("label").isNull, lit("Unknown")).otherwise(col("label"))
      )
      // Indicateur binaire pour faciliter les agrégations
      .withColumn("is_abnormal",
        when(col("label") === "Abnormal", lit(1)).otherwise(lit(0))
      )
      // Sévérité numérique par niveau (utile pour scoring)
      .withColumn("severity_score",
        when(col("level") === "FATAL", lit(5))
        .when(col("level") === "ERROR", lit(4))
        .when(col("level") === "WARN",  lit(2))
        .when(col("level") === "INFO",  lit(1))
        .otherwise(lit(0))
      )

    println(s"  Lignes enrichies après jointure : ${enriched.count()}")
    println(s"  Répartition des labels :")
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
        // ── Volume de logs ──────────────────────────────────────────────────────
        count("*").as("total_log_lines"),

        // ── Comptages par niveau ────────────────────────────────────────────────
        count(when(col("level") === "ERROR", 1)).as("error_count"),
        count(when(col("level") === "FATAL", 1)).as("fatal_count"),
        count(when(col("level") === "WARN",  1)).as("warn_count"),
        count(when(col("level") === "INFO",  1)).as("info_count"),

        // ── Score de sévérité total (somme des severity_score) ──────────────────
        sum("severity_score").as("total_severity_score"),
        round(avg("severity_score"), 3).as("avg_severity_score"),

        // ── Span temporel du job (première vs dernière entrée de log) ───────────
        min("timestamp").as("job_start"),
        max("timestamp").as("job_end"),

        // ── Nombre de composants distincts impliqués ────────────────────────────
        countDistinct("component").as("distinct_components"),

        // ── Ratio erreurs / total ────────────────────────────────────────────────
        round(
          (count(when(col("level") === "ERROR", 1)) +
           count(when(col("level") === "FATAL", 1))).cast(DoubleType)
          / count("*"),
          4
        ).as("error_ratio")
      )
      // ── Durée en secondes ──────────────────────────────────────────────────────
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
```

---

## 3. `build.sbt` mis à jour

```scala
name         := "hadoop-logs-etl"
version      := "1.0"
scalaVersion := "2.12.18"

libraryDependencies ++= Seq(
  // Spark — "provided" car disponible sur le cluster
  "org.apache.spark" %% "spark-core" % "3.4.1" % "provided",
  "org.apache.spark" %% "spark-sql"  % "3.4.1" % "provided",

  // Tests (optionnel mais recommandé)
  "org.scalatest"    %% "scalatest"  % "3.2.15" % "test"
)

// sbt-assembly : fat JAR sans conflits Spark
assembly / assemblyMergeStrategy := {
  case PathList("META-INF", "services", _*) => MergeStrategy.concat
  case PathList("META-INF", _*)             => MergeStrategy.discard
  case "reference.conf"                     => MergeStrategy.concat
  case _                                    => MergeStrategy.first
}

// Exclure Scala stdlib du JAR (déjà sur le cluster)
assembly / assemblyOption := (assembly / assemblyOption).value
  .withIncludeScala(false)
```

> Aucune dépendance externe n'est nécessaire pour le parsing regex — `spark-sql` contient déjà `regexp_extract`, `to_timestamp`, etc. Si tu voulais ajouter Kafka plus tard, tu n'ajouterais que `spark-sql-kafka-0-10`.

---

## 4. DAG Airflow mis à jour

```python
# dags/etl_hadoop_logs.py
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

default_args = {
    "owner": "data-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "email_on_failure": False,
}

# Chemins montés dans le volume Docker partagé
LOGS_PATH   = "/data/input/Hadoop_logs.log"
LABELS_PATH = "/data/input/abnormal_label.txt"
OUT_LOGS    = "/data/output/logs_enriched"
OUT_KPIS    = "/data/output/kpis_by_job"
JAR_PATH    = "/opt/airflow/jars/hadoop-logs-etl-assembly-1.0.jar"

with DAG(
    dag_id="hadoop_logs_etl_pipeline",
    default_args=default_args,
    description="ETL : parsing + jointure + KPIs sur logs Hadoop",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["etl", "spark", "scala", "hadoop-logs"],
) as dag:

    run_etl = SparkSubmitOperator(
        task_id="run_hadoop_logs_etl",
        application=JAR_PATH,
        java_class="EtlJob",        # nom de l'objet Scala (sans package)
        conn_id="spark_default",

        # ── Les 4 chemins passés comme args à main(args: Array[String]) ──────
        application_args=[
            LOGS_PATH,
            LABELS_PATH,
            OUT_LOGS,
            OUT_KPIS,
        ],

        conf={
            "spark.master":           "spark://spark-master:7077",
            "spark.executor.memory":  "1g",
            "spark.driver.memory":    "512m",
            "spark.executor.cores":   "1",
            # Active la sérialisation Kryo (meilleure perf sur gros fichiers)
            "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
        },
        name="hadoop_logs_etl_{{ ds }}",
        verbose=True,
    )
```

---

## 5. Commandes de build et vérification

```bash
# ── Build ──────────────────────────────────────────────────────────────────────
cd spark-job
sbt assembly
cp target/scala-2.12/hadoop-logs-etl-assembly-1.0.jar ../jars/

# ── Démarrage de la stack ──────────────────────────────────────────────────────
docker compose up -d

# ── Vérification des sorties après un run ─────────────────────────────────────
# Lire les KPIs directement depuis le Spark shell
docker exec -it <spark-master-container> /opt/bitnami/spark/bin/spark-shell

// dans spark-shell :
val kpis = spark.read.parquet("/data/output/kpis_by_job")
kpis.orderBy(org.apache.spark.sql.functions.desc("error_count")).show(20, false)

// jobs Abnormal avec le plus d'erreurs :
kpis.filter($"label" === "Abnormal")
    .orderBy(org.apache.spark.sql.functions.desc("error_ratio"))
    .show(10, false)
```

---

## Ce que tu vas obtenir en sortie

**`/data/output/logs_enriched/`** — chaque ligne de log avec ses colonnes parsées + `label` + `is_abnormal` + `severity_score`. C'est la table de fait complète, idéale pour Power BI.

**`/data/output/kpis_by_job/`** — une ligne par `job_id` avec : `error_count`, `fatal_count`, `error_ratio`, `total_severity_score`, `duration_seconds`, `distinct_components`. Ce sont les métriques à croiser avec le label `Abnormal` pour démontrer la valeur analytique du pipeline dans ton rapport.


# Master prompt


## CONTEXTE ET RÔLE
Tu es un Senior Data Engineer. Ton objectif est de générer un projet ETL local complet (Scala, Spark, Airflow, Docker) pour parser et analyser des logs Hadoop. Ne mets aucun code sous forme de "placeholder", écris le code complet pour chaque fichier.

## ARBORESCENCE ATTENDUE
hadoop-logs-etl/
├── docker-compose.yml
├── dags/
│   └── etl_hadoop_logs.py
├── spark-job/
│   ├── build.sbt
│   ├── project/
│   │   └── plugins.sbt
│   └── src/main/scala/com/minietl/
│       └── EtlJob.scala
├── data/
│   ├── input/
│   └── output/
└── jars/

## ÉTAPE 1 : DOCKER COMPOSE
Crée `docker-compose.yml` (v 3.8).
- Services Airflow (image `apache/airflow:2.8.1`) : postgres, airflow-init, airflow-scheduler, airflow-webserver.
- Services Spark (image `bitnami/spark:3.4.1`) : spark-master, spark-worker.
- Volumes à monter : `./dags:/opt/airflow/dags`, `./jars:/opt/airflow/jars` (et `/opt/spark/jars`), `./data:/data`.

## ÉTAPE 2 : SBT CONFIGURATION
- `spark-job/build.sbt` : Scala 2.12.18. Ajoute `spark-core` et `spark-sql` (3.4.1) en `% "provided"`. Configure `sbt-assembly` (exclus la Scala stdlib et gère le MergeStrategy).
- `spark-job/project/plugins.sbt` : Ajoute le plugin `sbt-assembly` (version 2.1.5).

## ÉTAPE 3 : LE JOB SCALA (EtlJob.scala)
Crée le script Scala dans le package `com.minietl`. Le script prend 4 arguments : chemins logs, labels, sortie enrichie, sortie KPIs.
Implémente 4 fonctions distinctes appelées dans le `main` :
1. **ingestData** : Lis `Hadoop_logs.log` en format texte pur (`.text()`), et `abnormal_label.txt` en format CSV sans header avec `\t` comme séparateur (colonnes : `job_id`, `label`).
2. **parseAndClean** : 
   - Regex principale : `^(\d{4}-\d{2}-\d{2})\s+(\d{2}:\d{2}:\d{2},\d{3})\s+(\w+)\s+([\w.$]+):\s*(.*)$`
   - Regex Job ID : `(job_\d+_\d+)`
   - Extrais date, time, level, component, message. 
   - Crée un timestamp avec `to_timestamp`.
   - Extrais `job_id` du message.
   - Filtre les lignes vides et effectue un `.dropDuplicates()`.
3. **joinWithLabels** : 
   - Fais un `.join(broadcast(labelsDf), Seq("job_id"), "left")`.
   - Remplace les labels nulls par "Unknown".
   - Ajoute `is_abnormal` (1 si Abnormal, sinon 0) et `severity_score` (FATAL=5, ERROR=4, WARN=2, INFO=1).
4. **computeKpis** : 
   - Grouppe par `job_id`, `label`, `is_abnormal`.
   - Calcule : `total_log_lines`, `error_count`, `fatal_count`, `total_severity_score`, `job_start` (min), `job_end` (max), `distinct_components`, et `duration_seconds`.
5. **Stockage** : Écris le DataFrame enrichi ET le DataFrame KPI en Parquet (mode `overwrite`, compression `snappy`).

## ÉTAPE 4 : DAG AIRFLOW
Crée `dags/etl_hadoop_logs.py`.
- Instancie un `SparkSubmitOperator`.
- Fais pointer vers `/opt/airflow/jars/hadoop-logs-etl-assembly-1.0.jar`.
- Configure : `spark.master=spark://spark-master:7077`, `spark.serializer=org.apache.spark.serializer.KryoSerializer`.
- Passe les 4 chemins (`/data/input/...` et `/data/output/...`) dans `application_args`.