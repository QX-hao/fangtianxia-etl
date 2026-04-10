package work.spark

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions.{lit, regexp_extract, trim, when}

import java.sql.DriverManager
import java.time.LocalDate
import java.time.format.DateTimeFormatter
import java.util.Properties
import scala.util.Try

object WarehouseUtils {

  case class BaseConfig(
      master: String,
      bizDate: String,
      sourceTable: String
  )

  case class OdsToDwdConfig(
      master: String,
      bizDate: String,
      odsBasePath: String,
      sourceTable: String,
      dwdDb: String
  )

  case class DwdToDwsConfig(
      master: String,
      bizDate: String,
      dwdDb: String,
      dwsDb: String
  )

  case class DwsToAdsConfig(
      master: String,
      bizDate: String,
      dwdDb: String,
      dwsDb: String,
      adsDb: String
  )

  case class AdsToMysqlConfig(
      master: String,
      bizDate: String,
      adsDb: String,
      mysqlHost: String,
      mysqlPort: Int,
      mysqlUser: String,
      mysqlPassword: String,
      mysqlAdsDatabase: String
  )

  case class KeywordRule(keyword: String, baseWeight: Int)

  def buildSpark(appName: String, master: String, enableHive: Boolean = true): SparkSession = {
    val builder = SparkSession.builder().appName(appName).master(master)
    val spark = if (enableHive) builder.enableHiveSupport().getOrCreate() else builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    spark
  }

  def parseArgs(args: Array[String]): Map[String, String] = {
    args.filter(_.startsWith("--"))
      .flatMap { arg =>
        val index = arg.indexOf("=")
        if (index <= 2) None else Some(arg.substring(2, index) -> arg.substring(index + 1))
      }
      .toMap
  }

  def parseInt(value: String, defaultValue: Int): Int = {
    Try(value.toInt).getOrElse(defaultValue)
  }

  def trimRightSlash(path: String): String = {
    if (path.endsWith("/")) path.dropRight(1) else path
  }

  def defaultBizDate(cli: Map[String, String]): String = {
    cli.getOrElse("bizDate", LocalDate.now().format(DateTimeFormatter.ISO_LOCAL_DATE))
  }

  def parseOdsToDwdConfig(cli: Map[String, String]): OdsToDwdConfig = {
    OdsToDwdConfig(
      master = cli.getOrElse("master", "yarn"),
      bizDate = defaultBizDate(cli),
      odsBasePath = trimRightSlash(cli.getOrElse("odsBasePath", "/bigdata/ods/fangtianxia")),
      sourceTable = cli.getOrElse("sourceTable", "houses"),
      dwdDb = cli.getOrElse("dwdDb", "dwd_fangtianxia")
    )
  }

  def parseDwdToDwsConfig(cli: Map[String, String]): DwdToDwsConfig = {
    DwdToDwsConfig(
      master = cli.getOrElse("master", "yarn"),
      bizDate = defaultBizDate(cli),
      dwdDb = cli.getOrElse("dwdDb", "dwd_fangtianxia"),
      dwsDb = cli.getOrElse("dwsDb", "dws_fangtianxia")
    )
  }

  def parseDwsToAdsConfig(cli: Map[String, String]): DwsToAdsConfig = {
    DwsToAdsConfig(
      master = cli.getOrElse("master", "yarn"),
      bizDate = defaultBizDate(cli),
      dwdDb = cli.getOrElse("dwdDb", "dwd_fangtianxia"),
      dwsDb = cli.getOrElse("dwsDb", "dws_fangtianxia"),
      adsDb = cli.getOrElse("adsDb", "ads_fangtianxia")
    )
  }

  def parseAdsToMysqlConfig(cli: Map[String, String]): AdsToMysqlConfig = {
    AdsToMysqlConfig(
      master = cli.getOrElse("master", "yarn"),
      bizDate = defaultBizDate(cli),
      adsDb = cli.getOrElse("adsDb", "ads_fangtianxia"),
      mysqlHost = cli.getOrElse("mysqlHost", "192.168.12.179"),
      mysqlPort = parseInt(cli.getOrElse("mysqlPort", "3306"), 3306),
      mysqlUser = cli.getOrElse("mysqlUser", "root"),
      mysqlPassword = cli.getOrElse("mysqlPassword", "123456"),
      mysqlAdsDatabase = cli.getOrElse("mysqlAdsDatabase", "fangtianxia")
    )
  }

  def createDatabaseIfNotExists(spark: SparkSession, db: String): Unit = {
    spark.sql(s"CREATE DATABASE IF NOT EXISTS $db")
  }

  def readTableByDt(spark: SparkSession, table: String, dt: String): DataFrame = {
    spark.table(table).where(s"dt = '$dt'")
  }

  def writePartitionedTable(
      spark: SparkSession,
      df: DataFrame,
      fullTableName: String,
      bizDate: String
  ): Unit = {
    val parts = fullTableName.split("\\.", 2)
    val exists =
      if (parts.length == 2) spark.catalog.tableExists(parts(0), parts(1))
      else spark.catalog.tableExists(fullTableName)

    if (!exists) {
      df.write
        .mode("overwrite")
        .format("parquet")
        .partitionBy("dt")
        .saveAsTable(fullTableName)
    } else {
      spark.sql(s"ALTER TABLE $fullTableName DROP IF EXISTS PARTITION (dt='${bizDate}')")
      df.write
        .mode("append")
        .insertInto(fullTableName)
    }
  }

  def ensureMysqlDatabase(
      mysqlRootUrl: String,
      user: String,
      password: String,
      database: String
  ): Unit = {
    Class.forName("com.mysql.cj.jdbc.Driver")
    val conn = DriverManager.getConnection(mysqlRootUrl, user, password)
    try {
      val stmt = conn.createStatement()
      try {
        stmt.execute(s"CREATE DATABASE IF NOT EXISTS `${database}` DEFAULT CHARACTER SET utf8mb4")
      } finally {
        stmt.close()
      }
    } finally {
      conn.close()
    }
  }

  def writeMysql(df: DataFrame, jdbcUrl: String, table: String, props: Properties): Unit = {
    df.write
      .mode("overwrite")
      .option("truncate", "true")
      .jdbc(jdbcUrl, table, props)
  }

  def buildMysqlRootUrl(host: String, port: Int): String = {
    s"jdbc:mysql://$host:$port/?useUnicode=true&characterEncoding=utf8&serverTimezone=Asia/Shanghai&useSSL=false&allowPublicKeyRetrieval=true"
  }

  def buildMysqlDbUrl(host: String, port: Int, db: String): String = {
    s"jdbc:mysql://$host:$port/$db?useUnicode=true&characterEncoding=utf8&serverTimezone=Asia/Shanghai&useSSL=false&allowPublicKeyRetrieval=true"
  }

  def parseNumber(raw: Column, invalidTokens: Set[String]): Column = {
    val value = trim(raw)
    val numberText = regexp_extract(value, "([0-9]+\\.?[0-9]*)", 1)

    when(value.isNull || value === "", lit(null).cast("double"))
      .when(value.isin(invalidTokens.toSeq: _*), lit(null).cast("double"))
      .when(numberText === "", lit(null).cast("double"))
      .otherwise(numberText.cast("double"))
  }

  def fillUnknown(c: Column, fallback: String): Column = {
    when(c.isNull || trim(c) === "", lit(fallback)).otherwise(c)
  }
}
