package work.spark

import java.util.Properties

object AdsToMysqlHouses {

  def main(args: Array[String]): Unit = {
    val cli = WarehouseUtils.parseArgs(args)
    val config = WarehouseUtils.parseAdsToMysqlConfig(cli)

    val spark = WarehouseUtils.buildSpark("AdsToMysqlHouses", config.master, enableHive = true)

    println(s"bizDate: ${config.bizDate}")
    println(s"master: ${config.master}")

    val mysqlRootUrl = WarehouseUtils.buildMysqlRootUrl(config.mysqlHost, config.mysqlPort)
    val mysqlAdsUrl = WarehouseUtils.buildMysqlDbUrl(config.mysqlHost, config.mysqlPort, config.mysqlAdsDatabase)

    WarehouseUtils.ensureMysqlDatabase(
      mysqlRootUrl,
      config.mysqlUser,
      config.mysqlPassword,
      config.mysqlAdsDatabase
    )

    val jdbcProps = new Properties()
    jdbcProps.setProperty("user", config.mysqlUser)
    jdbcProps.setProperty("password", config.mysqlPassword)
    jdbcProps.setProperty("driver", "com.mysql.cj.jdbc.Driver")

    val adsRegionDistribution = WarehouseUtils.readTableByDt(
      spark,
      s"${config.adsDb}.ads_houses_region_distribution_di",
      config.bizDate
    )
    val adsRegionAvgPrice = WarehouseUtils.readTableByDt(
      spark,
      s"${config.adsDb}.ads_houses_region_avg_price_di",
      config.bizDate
    )
    val adsDecorationDistribution = WarehouseUtils.readTableByDt(
      spark,
      s"${config.adsDb}.ads_houses_decoration_distribution_di",
      config.bizDate
    )
    val adsPriceYearTrend = WarehouseUtils.readTableByDt(
      spark,
      s"${config.adsDb}.ads_houses_price_year_trend_di",
      config.bizDate
    )
    val adsPriceAreaScatter = WarehouseUtils.readTableByDt(
      spark,
      s"${config.adsDb}.ads_houses_price_area_scatter_di",
      config.bizDate
    )
    val adsListDetail = WarehouseUtils.readTableByDt(
      spark,
      s"${config.adsDb}.ads_houses_list_detail_di",
      config.bizDate
    )
    val adsWordCloud = WarehouseUtils.readTableByDt(
      spark,
      s"${config.adsDb}.ads_houses_word_cloud_di",
      config.bizDate
    )

    WarehouseUtils.writeMysql(adsRegionDistribution, mysqlAdsUrl, "ads_houses_region_distribution", jdbcProps)
    WarehouseUtils.writeMysql(adsRegionAvgPrice, mysqlAdsUrl, "ads_houses_region_avg_price", jdbcProps)
    WarehouseUtils.writeMysql(adsDecorationDistribution, mysqlAdsUrl, "ads_houses_decoration_distribution", jdbcProps)
    WarehouseUtils.writeMysql(adsPriceYearTrend, mysqlAdsUrl, "ads_houses_price_year_trend", jdbcProps)
    WarehouseUtils.writeMysql(adsPriceAreaScatter, mysqlAdsUrl, "ads_houses_price_area_scatter", jdbcProps)
    WarehouseUtils.writeMysql(adsListDetail, mysqlAdsUrl, "ads_houses_list_detail", jdbcProps)
    WarehouseUtils.writeMysql(adsWordCloud, mysqlAdsUrl, "ads_houses_word_cloud", jdbcProps)

    println("ads -> mysql finished.")
    spark.stop()
  }
}
