package work.spark

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{current_timestamp, lit}

import java.time.LocalDate
import java.time.format.DateTimeFormatter
import scala.util.Try

object MysqlToHDFS {

  case class JobConfig(
      master: String,
      mysqlHost: String,
      mysqlPort: Int,
      mysqlUser: String,
      mysqlPassword: String,
      mysqlDatabase: Option[String],
      sourceTable: String,
      odsBasePath: String,
      bizDate: String
  )

  def main(args: Array[String]): Unit = {
    val cli = parseArgs(args)

    val config = JobConfig(
      master = cli.getOrElse("master", "yarn"),
      mysqlHost = cli.getOrElse("mysqlHost", "192.168.12.179"),
      mysqlPort = parseInt(cli.getOrElse("mysqlPort", "3306"), 3306),
      mysqlUser = cli.getOrElse("mysqlUser", "root"),
      mysqlPassword = cli.getOrElse("mysqlPassword", "123456"),
      mysqlDatabase = cli.get("mysqlDatabase"),
      sourceTable = cli.getOrElse("sourceTable", "houses"),
      odsBasePath = trimRightSlash(cli.getOrElse("odsBasePath", "/bigdata/ods/fangtianxia")),
      bizDate = cli.getOrElse(
        "bizDate",
        LocalDate.now().format(DateTimeFormatter.ISO_LOCAL_DATE)
      )
    )

    val spark = SparkSession.builder()
      .appName("MysqlToHDFS-ODS")
      .master(config.master)
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    val database = config.mysqlDatabase.getOrElse(detectDatabase(spark, config))
    val jdbcUrl = buildJdbcUrl(config.mysqlHost, config.mysqlPort, database)
    val targetPath = s"${config.odsBasePath}/${config.sourceTable}"

    println(s"source: ${database}.${config.sourceTable}")
    println(s"target: $targetPath")
    println(s"bizDate: ${config.bizDate}")
    println(s"master: ${config.master}")

    val sourceDf = spark.read
      .format("jdbc")
      .option("url", jdbcUrl)
      .option("dbtable", config.sourceTable)
      .option("user", config.mysqlUser)
      .option("password", config.mysqlPassword)
      .option("driver", "com.mysql.cj.jdbc.Driver")
      .option("fetchsize", "1000")
      .load()

    val odsDf = sourceDf
      .withColumn("ods_dt", lit(config.bizDate))
      .withColumn("etl_time", current_timestamp())

    odsDf.write
      .mode("overwrite")
      .partitionBy("ods_dt")
      .parquet(targetPath)

    println("mysql -> hdfs ods sync finished.")
    spark.stop()
  }

  private def buildJdbcUrl(host: String, port: Int, db: String): String = {
    s"jdbc:mysql://$host:$port/$db?useUnicode=true&characterEncoding=utf8&serverTimezone=Asia/Shanghai&useSSL=false&allowPublicKeyRetrieval=true"
  }

  private def detectDatabase(spark: SparkSession, config: JobConfig): String = {
    val infoSchemaUrl =
      s"jdbc:mysql://${config.mysqlHost}:${config.mysqlPort}/information_schema?useUnicode=true&characterEncoding=utf8&serverTimezone=Asia/Shanghai&useSSL=false&allowPublicKeyRetrieval=true"

    val sql =
      s"""(SELECT table_schema
         | FROM tables
         | WHERE table_name = '${config.sourceTable}'
         |   AND table_schema NOT IN ('information_schema', 'mysql', 'performance_schema', 'sys')
         | ORDER BY table_schema) t""".stripMargin

    val schemas = spark.read
      .format("jdbc")
      .option("url", infoSchemaUrl)
      .option("dbtable", sql)
      .option("user", config.mysqlUser)
      .option("password", config.mysqlPassword)
      .option("driver", "com.mysql.cj.jdbc.Driver")
      .load()
      .collect()
      .map(_.getString(0))

    if (schemas.isEmpty) {
      throw new IllegalArgumentException(
        s"Cannot find table `${config.sourceTable}` in MySQL. Please pass --mysqlDatabase=xxx explicitly."
      )
    }

    if (schemas.length > 1) {
      println(
        s"Multiple databases contain `${config.sourceTable}`: ${schemas.mkString(", ")}; use ${schemas.head} by default."
      )
    }

    schemas.head
  }

  private def parseArgs(args: Array[String]): Map[String, String] = {
    args.filter(_.startsWith("--"))
      .flatMap { arg =>
        val index = arg.indexOf("=")
        if (index <= 2) None
        else Some(arg.substring(2, index) -> arg.substring(index + 1))
      }.toMap
  }

  private def parseInt(value: String, defaultValue: Int): Int = {
    Try(value.toInt).getOrElse(defaultValue)
  }

  private def trimRightSlash(path: String): String = {
    if (path.endsWith("/")) path.dropRight(1) else path
  }
}
