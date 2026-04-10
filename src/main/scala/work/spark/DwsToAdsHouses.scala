package work.spark

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object DwsToAdsHouses {

  def main(args: Array[String]): Unit = {
    val cli = WarehouseUtils.parseArgs(args)
    val config = WarehouseUtils.parseDwsToAdsConfig(cli)

    val spark = WarehouseUtils.buildSpark("DwsToAdsHouses", config.master, enableHive = true)
    import spark.implicits._

    println(s"bizDate: ${config.bizDate}")
    println(s"master: ${config.master}")

    WarehouseUtils.createDatabaseIfNotExists(spark, config.adsDb)

    val dwdDf = WarehouseUtils.readTableByDt(spark, s"${config.dwdDb}.dwd_houses_di", config.bizDate)
    val dwsRegion = WarehouseUtils.readTableByDt(spark, s"${config.dwsDb}.dws_houses_region_stats_di", config.bizDate)
    val dwsDecoration = WarehouseUtils.readTableByDt(spark, s"${config.dwsDb}.dws_houses_decoration_stats_di", config.bizDate)
    val dwsYearTrend = WarehouseUtils.readTableByDt(spark, s"${config.dwsDb}.dws_houses_year_trend_di", config.bizDate)
    val dwsScatter = WarehouseUtils.readTableByDt(spark, s"${config.dwsDb}.dws_houses_price_area_scatter_di", config.bizDate)

    val adsRegionDistribution = dwsRegion
      .select(
        col("region"),
        col("house_count").as("count"),
        col("dt")
      )
      .orderBy(desc("count"))

    val adsRegionAvgPrice = dwsRegion
      .select(
        col("region"),
        col("avg_price"),
        col("house_count"),
        col("dt")
      )
      .orderBy(desc("avg_price"))

    val adsDecorationDistribution = dwsDecoration
      .select(
        col("decoration"),
        col("count"),
        col("dt")
      )
      .orderBy(desc("count"))

    val adsPriceYearTrend = dwsYearTrend
      .orderBy(desc("year_num"))
      .select(
        col("year"),
        col("avg_price"),
        col("house_count"),
        col("dt")
      )

    val adsPriceAreaScatter = dwsScatter
      .select(
        col("price"),
        col("area"),
        col("house_type"),
        col("region"),
        col("community"),
        col("dt")
      )

    val adsListDetail = dwdDf.select(
      col("id"),
      WarehouseUtils.fillUnknown(col("title"), "").as("title"),
      WarehouseUtils.fillUnknown(col("price_raw"), "").as("price"),
      col("price_wan"),
      WarehouseUtils.fillUnknown(col("house_type"), "").as("house_type"),
      WarehouseUtils.fillUnknown(col("house_area_raw"), "").as("house_area"),
      col("house_area_sqm"),
      WarehouseUtils.fillUnknown(col("house_orientation"), "").as("house_orientation"),
      WarehouseUtils.fillUnknown(col("unit_price_raw"), "").as("unit_price"),
      col("unit_price_num"),
      WarehouseUtils.fillUnknown(col("house_floor"), "").as("house_floor"),
      WarehouseUtils.fillUnknown(col("house_decoration_std"), "").as("house_decoration"),
      WarehouseUtils.fillUnknown(col("house_year"), "").as("house_year"),
      col("house_year_num"),
      WarehouseUtils.fillUnknown(col("house_list_time"), "").as("house_list_time"),
      WarehouseUtils.fillUnknown(col("house_community"), "").as("house_community"),
      WarehouseUtils.fillUnknown(col("house_region_std"), "").as("house_region"),
      WarehouseUtils.fillUnknown(col("house_detail_area"), "").as("house_detail_area"),
      lit(config.bizDate).as("dt")
    )

    val allTitles = dwdDf
      .select(col("title"))
      .where(col("title").isNotNull && length(trim(col("title"))) > 0)
      .as[String]
      .collect()
      .mkString(" ")

    val keywordRules = Seq(
      WarehouseUtils.KeywordRule("梅溪湖", 10), WarehouseUtils.KeywordRule("岳麓", 8),
      WarehouseUtils.KeywordRule("雨花", 8), WarehouseUtils.KeywordRule("开福", 8),
      WarehouseUtils.KeywordRule("天心", 8), WarehouseUtils.KeywordRule("芙蓉", 8),
      WarehouseUtils.KeywordRule("望城", 8), WarehouseUtils.KeywordRule("长沙县", 8),
      WarehouseUtils.KeywordRule("地铁", 9), WarehouseUtils.KeywordRule("地铁口", 10),
      WarehouseUtils.KeywordRule("双地铁", 12), WarehouseUtils.KeywordRule("正地铁", 11),
      WarehouseUtils.KeywordRule("三房", 7), WarehouseUtils.KeywordRule("两房", 6),
      WarehouseUtils.KeywordRule("四房", 8), WarehouseUtils.KeywordRule("大平层", 9),
      WarehouseUtils.KeywordRule("平层", 7), WarehouseUtils.KeywordRule("复式", 8),
      WarehouseUtils.KeywordRule("别墅", 10), WarehouseUtils.KeywordRule("精装", 8),
      WarehouseUtils.KeywordRule("精装修", 9), WarehouseUtils.KeywordRule("豪华装修", 10),
      WarehouseUtils.KeywordRule("简装", 5), WarehouseUtils.KeywordRule("毛坯", 4),
      WarehouseUtils.KeywordRule("清水", 4), WarehouseUtils.KeywordRule("湖景", 9),
      WarehouseUtils.KeywordRule("江景", 9), WarehouseUtils.KeywordRule("公园", 7),
      WarehouseUtils.KeywordRule("学区", 8), WarehouseUtils.KeywordRule("名校", 9),
      WarehouseUtils.KeywordRule("商圈", 7), WarehouseUtils.KeywordRule("商业", 6),
      WarehouseUtils.KeywordRule("满五", 6), WarehouseUtils.KeywordRule("满二", 5),
      WarehouseUtils.KeywordRule("唯一", 6), WarehouseUtils.KeywordRule("诚售", 5),
      WarehouseUtils.KeywordRule("急售", 6), WarehouseUtils.KeywordRule("业主", 4),
      WarehouseUtils.KeywordRule("大户型", 7), WarehouseUtils.KeywordRule("小户型", 5),
      WarehouseUtils.KeywordRule("赠送", 6), WarehouseUtils.KeywordRule("露台", 7),
      WarehouseUtils.KeywordRule("阳台", 4), WarehouseUtils.KeywordRule("一线", 8),
      WarehouseUtils.KeywordRule("核心", 7), WarehouseUtils.KeywordRule("品质", 7),
      WarehouseUtils.KeywordRule("高端", 8), WarehouseUtils.KeywordRule("改善", 6),
      WarehouseUtils.KeywordRule("投资", 5)
    )

    val wordRows = keywordRules.flatMap { rule =>
      val count = countOccurrences(allTitles, rule.keyword)
      if (count > 0) {
        val value = (rule.baseWeight * (1 + count * 0.5)).toInt
        Some((rule.keyword, value, count, config.bizDate))
      } else {
        None
      }
    }

    val adsWordCloud = wordRows
      .toDF("name", "value", "count", "dt")
      .orderBy(desc("value"))
      .limit(50)

    WarehouseUtils.writePartitionedTable(
      spark,
      adsRegionDistribution,
      s"${config.adsDb}.ads_houses_region_distribution_di",
      config.bizDate
    )
    WarehouseUtils.writePartitionedTable(
      spark,
      adsRegionAvgPrice,
      s"${config.adsDb}.ads_houses_region_avg_price_di",
      config.bizDate
    )
    WarehouseUtils.writePartitionedTable(
      spark,
      adsDecorationDistribution,
      s"${config.adsDb}.ads_houses_decoration_distribution_di",
      config.bizDate
    )
    WarehouseUtils.writePartitionedTable(
      spark,
      adsPriceYearTrend,
      s"${config.adsDb}.ads_houses_price_year_trend_di",
      config.bizDate
    )
    WarehouseUtils.writePartitionedTable(
      spark,
      adsPriceAreaScatter,
      s"${config.adsDb}.ads_houses_price_area_scatter_di",
      config.bizDate
    )
    WarehouseUtils.writePartitionedTable(
      spark,
      adsListDetail,
      s"${config.adsDb}.ads_houses_list_detail_di",
      config.bizDate
    )
    WarehouseUtils.writePartitionedTable(
      spark,
      adsWordCloud,
      s"${config.adsDb}.ads_houses_word_cloud_di",
      config.bizDate
    )

    println("dws -> ads finished.")
    spark.stop()
  }

  private def countOccurrences(content: String, keyword: String): Int = {
    if (content == null || keyword == null || keyword.isEmpty) {
      return 0
    }

    var index = 0
    var count = 0
    while (index >= 0 && index < content.length) {
      index = content.indexOf(keyword, index)
      if (index >= 0) {
        count += 1
        index += keyword.length
      }
    }
    count
  }
}
