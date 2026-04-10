package work.spark

import org.apache.spark.sql.functions._

object DwdToDwsHouses {

  def main(args: Array[String]): Unit = {
    val cli = WarehouseUtils.parseArgs(args)
    val config = WarehouseUtils.parseDwdToDwsConfig(cli)

    val spark = WarehouseUtils.buildSpark("DwdToDwsHouses", config.master, enableHive = true)

    println(s"bizDate: ${config.bizDate}")
    println(s"master: ${config.master}")

    WarehouseUtils.createDatabaseIfNotExists(spark, config.dwsDb)

    val dwdDf = WarehouseUtils.readTableByDt(spark, s"${config.dwdDb}.dwd_houses_di", config.bizDate)

    if (dwdDf.take(1).isEmpty) {
      throw new IllegalArgumentException(
        s"No DWD data found in ${config.dwdDb}.dwd_houses_di for dt=${config.bizDate}."
      )
    }

    val regionStats = dwdDf.groupBy(col("house_region_std").as("region"))
      .agg(
        count(lit(1)).as("house_count"),
        round(avg(col("price_wan")), 2).as("avg_price")
      )
      .withColumn("dt", lit(config.bizDate))

    val decorationStats = dwdDf.groupBy(col("house_decoration_std").as("decoration"))
      .agg(count(lit(1)).as("count"))
      .withColumn("dt", lit(config.bizDate))

    val yearTrend = dwdDf.filter(col("house_year_num").isNotNull && col("price_wan").isNotNull)
      .groupBy(
        col("house_year").as("year"),
        col("house_year_num").as("year_num")
      )
      .agg(
        round(avg(col("price_wan")), 2).as("avg_price"),
        count(lit(1)).as("house_count")
      )
      .withColumn("dt", lit(config.bizDate))

    val scatter = dwdDf.filter(col("price_wan").isNotNull && col("house_area_sqm").isNotNull)
      .select(
        col("price_wan").as("price"),
        col("house_area_sqm").as("area"),
        WarehouseUtils.fillUnknown(col("house_type"), "未知").as("house_type"),
        WarehouseUtils.fillUnknown(col("house_region_std"), "未知").as("region"),
        WarehouseUtils.fillUnknown(col("house_community"), "未知").as("community"),
        lit(config.bizDate).as("dt")
      )

    WarehouseUtils.writePartitionedTable(
      spark,
      regionStats,
      s"${config.dwsDb}.dws_houses_region_stats_di",
      config.bizDate
    )
    WarehouseUtils.writePartitionedTable(
      spark,
      decorationStats,
      s"${config.dwsDb}.dws_houses_decoration_stats_di",
      config.bizDate
    )
    WarehouseUtils.writePartitionedTable(
      spark,
      yearTrend,
      s"${config.dwsDb}.dws_houses_year_trend_di",
      config.bizDate
    )
    WarehouseUtils.writePartitionedTable(
      spark,
      scatter,
      s"${config.dwsDb}.dws_houses_price_area_scatter_di",
      config.bizDate
    )

    println("dwd -> dws finished.")
    spark.stop()
  }
}
