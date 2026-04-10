package work.spark

import org.apache.spark.sql.functions._

object OdsToDwdHouses {

  def main(args: Array[String]): Unit = {
    val cli = WarehouseUtils.parseArgs(args)
    val config = WarehouseUtils.parseOdsToDwdConfig(cli)

    val spark = WarehouseUtils.buildSpark("OdsToDwdHouses", config.master, enableHive = true)

    println(s"bizDate: ${config.bizDate}")
    println(s"master: ${config.master}")

    WarehouseUtils.createDatabaseIfNotExists(spark, config.dwdDb)

    val odsPath = s"${config.odsBasePath}/${config.sourceTable}"
    val odsRaw = spark.read.parquet(odsPath)
    val odsDf =
      if (odsRaw.columns.contains("ods_dt")) odsRaw.filter(col("ods_dt") === config.bizDate)
      else odsRaw

    if (odsDf.take(1).isEmpty) {
      throw new IllegalArgumentException(
        s"No ODS data found in $odsPath for bizDate=${config.bizDate}."
      )
    }

    val priceRaw = trim(col("price"))
    val areaRaw = trim(col("house_area"))
    val unitPriceRaw = trim(col("unit_price"))
    val decorationRaw = trim(col("house_decoration"))
    val regionRaw = trim(col("house_region"))
    val yearRaw = trim(col("house_year"))

    val yearNum = regexp_extract(yearRaw, "(\\d{4})", 1).cast("int")
    val decorationStd = when(
      decorationRaw.isNull || decorationRaw === "" || decorationRaw === "暂无",
      lit("未标注")
    ).when(
      decorationRaw.isin("精装", "精装修"),
      lit("精装修")
    ).when(
      decorationRaw.isin("简装", "简装修"),
      lit("简装修")
    ).otherwise(decorationRaw)
    val regionStd = when(regionRaw.isNull || regionRaw === "", lit("未知")).otherwise(regionRaw)
    val houseYearStd = when(yearNum.isNotNull, concat(yearNum.cast("string"), lit("年"))).otherwise(yearRaw)

    val dwdDf = odsDf.select(
      col("id").cast("bigint").as("id"),
      trim(col("title")).as("title"),
      col("price").as("price_raw"),
      WarehouseUtils.parseNumber(priceRaw, Set("暂无", "面议")).as("price_wan"),
      trim(col("house_type")).as("house_type"),
      col("house_area").as("house_area_raw"),
      WarehouseUtils.parseNumber(areaRaw, Set("暂无")).as("house_area_sqm"),
      trim(col("house_orientation")).as("house_orientation"),
      col("unit_price").as("unit_price_raw"),
      WarehouseUtils.parseNumber(unitPriceRaw, Set("暂无", "面议")).as("unit_price_num"),
      trim(col("house_floor")).as("house_floor"),
      col("house_decoration").as("house_decoration_raw"),
      decorationStd.as("house_decoration_std"),
      col("house_year").as("house_year_raw"),
      houseYearStd.as("house_year"),
      yearNum.as("house_year_num"),
      trim(col("house_list_time")).as("house_list_time"),
      trim(col("house_community")).as("house_community"),
      regionRaw.as("house_region"),
      regionStd.as("house_region_std"),
      trim(col("house_detail_area")).as("house_detail_area"),
      trim(col("crawl_time")).as("crawl_time"),
      col("created_at").cast("timestamp").as("created_at"),
      col("updated_at").cast("timestamp").as("updated_at"),
      col("etl_time").cast("timestamp").as("ods_etl_time"),
      lit(config.bizDate).as("dt")
    )

    WarehouseUtils.writePartitionedTable(
      spark,
      dwdDf,
      s"${config.dwdDb}.dwd_houses_di",
      config.bizDate
    )

    println("ods -> dwd finished.")
    spark.stop()
  }
}
