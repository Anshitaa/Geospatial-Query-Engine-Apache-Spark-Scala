package cse511

import org.apache.spark.sql.SparkSession

object SpatialQuery extends App {

  // Modified ST_Contains: Checks if a point lies inside a given rectangle
  def ST_Contains(queryRectangle: String, pointString: String): Boolean = {
    val rectCoords = queryRectangle.split(",").map(_.trim.toDouble)
    val pointCoords = pointString.split(",").map(_.trim.toDouble)

    val Array(x1, y1, x2, y2) = rectCoords
    val Array(px, py) = pointCoords

    val (minX, maxX) = (Math.min(x1, x2), Math.max(x1, x2))
    val (minY, maxY) = (Math.min(y1, y2), Math.max(y1, y2))

    px >= minX && px <= maxX && py >= minY && py <= maxY
  }

  // Modified ST_Within: Checks if the Euclidean distance between two points is within a threshold
  def ST_Within(pointString1: String, pointString2: String, distance: Double): Boolean = {
    val Array(x1, y1) = pointString1.split(",").map(_.trim.toDouble)
    val Array(x2, y2) = pointString2.split(",").map(_.trim.toDouble)

    Math.hypot(x2 - x1, y2 - y1) <= distance
  }

  def runRangeQuery(spark: SparkSession, arg1: String, arg2: String): Long = {
    val pointDf = spark.read.format("com.databricks.spark.csv").option("delimiter", "\t").option("header", "false").load(arg1);
    pointDf.createOrReplaceTempView("point")

    spark.udf.register("ST_Contains", (queryRectangle: String, pointString: String) => ST_Contains(queryRectangle, pointString))

    val resultDf = spark.sql("select * from point where ST_Contains('" + arg2 + "',point._c0)")
    resultDf.show()

    resultDf.count()
  }

  def runRangeJoinQuery(spark: SparkSession, arg1: String, arg2: String): Long = {
    val pointDf = spark.read.format("com.databricks.spark.csv").option("delimiter", "\t").option("header", "false").load(arg1);
    pointDf.createOrReplaceTempView("point")

    val rectangleDf = spark.read.format("com.databricks.spark.csv").option("delimiter", "\t").option("header", "false").load(arg2);
    rectangleDf.createOrReplaceTempView("rectangle")

    spark.udf.register("ST_Contains", (queryRectangle: String, pointString: String) => ST_Contains(queryRectangle, pointString))

    val resultDf = spark.sql("select * from rectangle,point where ST_Contains(rectangle._c0,point._c0)")
    resultDf.show()

    resultDf.count()
  }

  def runDistanceQuery(spark: SparkSession, arg1: String, arg2: String, arg3: String): Long = {
    val pointDf = spark.read.format("com.databricks.spark.csv").option("delimiter", "\t").option("header", "false").load(arg1);
    pointDf.createOrReplaceTempView("point")

    spark.udf.register("ST_Within", (pointString1: String, pointString2: String, distance: Double) => ST_Within(pointString1, pointString2, distance))

    val resultDf = spark.sql("select * from point where ST_Within(point._c0,'" + arg2 + "'," + arg3 + ")")
    resultDf.show()

    resultDf.count()
  }

  def runDistanceJoinQuery(spark: SparkSession, arg1: String, arg2: String, arg3: String): Long = {
    val pointDf = spark.read.format("com.databricks.spark.csv").option("delimiter", "\t").option("header", "false").load(arg1);
    pointDf.createOrReplaceTempView("point1")

    val pointDf2 = spark.read.format("com.databricks.spark.csv").option("delimiter", "\t").option("header", "false").load(arg2);
    pointDf2.createOrReplaceTempView("point2")

    spark.udf.register("ST_Within", (pointString1: String, pointString2: String, distance: Double) => ST_Within(pointString1, pointString2, distance))
    val resultDf = spark.sql("select * from point1 p1, point2 p2 where ST_Within(p1._c0, p2._c0, " + arg3 + ")")
    resultDf.show()

    resultDf.count()
  }
}
