# Databricks notebook source
# DBTITLE 1,Create A Dataframe
df=spark.read.format('csv').option("inferSchema","true").option("header","true").load("/Volumes/workspace/pyspark_project/googleplaystore/googleplaystore.csv")

# COMMAND ----------

# DBTITLE 1,Import Libraries
import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType,StructField,StringType,IntegerType 
from pyspark.sql.functions import *

# COMMAND ----------

# DBTITLE 1,Count Number of records
df.count()

# COMMAND ----------

# DBTITLE 1,Import Libraries
import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType,StructField,StringType,IntegerType
from pyspark.sql.functions import *

# COMMAND ----------

# DBTITLE 1,See The First Record
df.show(1)

# COMMAND ----------

# DBTITLE 1,Print Schema
df.printSchema()


# COMMAND ----------

# DBTITLE 1,DataCleaning
df=df.drop('Android Ver','Content Rating','size','Last Updated','Current Ver')
df.show()

# COMMAND ----------

# DBTITLE 1,Check Schema Again
df.printSchema()

# COMMAND ----------

# DBTITLE 1,Conversion into another Datatype
from pyspark.sql.functions import col, regexp_replace, when
from pyspark.sql.types import IntegerType, FloatType

df = (
    df
    .withColumn("Rating",when(isnan(expr("try_cast(Rating as FLOAT)")), None).otherwise(expr("try_cast(Rating as FLOAT)")))
    .withColumn("Reviews",expr("try_cast(regexp_replace(trim(Reviews), '[^0-9]', '') as INT)"))
    .withColumn("Installs",expr("try_cast(regexp_replace(Installs, '[^0-9]', '') as INT)"))
    .withColumn("Price",expr("try_cast(regexp_replace(Price, '[$]', '') as FLOAT)")))

# COMMAND ----------

# DBTITLE 1,Display the Dataframe Again


df.show()


# COMMAND ----------

# DBTITLE 1,Create a Temporary View
df.createOrReplaceTempView("PlayStore_apps")


# COMMAND ----------

# DBTITLE 1,Check is SQL Query is Working
# MAGIC %sql
# MAGIC SELECT * FROM PlayStore_apps;

# COMMAND ----------

# DBTITLE 1,SEE IF SAME APP HAS REPEATED IN TABLE
# MAGIC %sql
# MAGIC   SELECT App,COUNT(*) FROM PlayStore_apps GROUP BY App HAVING COUNT(*)>1
# MAGIC

# COMMAND ----------

# DBTITLE 1,TOP 10 REVIEWS GIVEN TO APP
# MAGIC %sql
# MAGIC SELECT App,SUM(Reviews) FROM PlayStore_apps GROUP BY App ORDER BY SUM(Reviews) DESC LIMIT 10
# MAGIC

# COMMAND ----------

# DBTITLE 1,Top 10 Installs  of type free
# MAGIC %sql
# MAGIC WITH CTE_1 AS(
# MAGIC   SELECT App,SUM(Installs) AS INSTALLS FROM PlayStore_apps WHERE Type='Free' GROUP BY App 
# MAGIC ) SELECT * FROM CTE_1 ORDER BY INSTALLS DESC LIMIT 10;
# MAGIC

# COMMAND ----------

# DBTITLE 1,Top 10 Installs of type paid
# MAGIC %sql
# MAGIC WITH CTE_2 AS(
# MAGIC   SELECT App,SUM(Installs) AS INSTALLS FROM PlayStore_apps WHERE Type='Paid' GROUP BY App 
# MAGIC ) SELECT * FROM CTE_2 ORDER BY INSTALLS DESC LIMIT 10;

# COMMAND ----------

# DBTITLE 1,Top 10 Installs apps and Their Distribution(free/paid)
# MAGIC %sql
# MAGIC WITH CTE_3 AS(
# MAGIC   SELECT App,Type,SUM(Installs) AS Installs FROM PlayStore_apps GROUP BY App,Type
# MAGIC ) SELECT * FROM CTE_3 ORDER BY Installs DESC LIMIT 10
# MAGIC

# COMMAND ----------

# DBTITLE 1,Category wise Distribution of Installed Apps
# MAGIC %sql
# MAGIC WITH CTE_4 AS(
# MAGIC   SELECT Category,SUM(Installs) AS INSTALLS FROM PlayStore_apps GROUP BY Category ORDER BY Installs DESC
# MAGIC )SELECT * FROM CTE_4;
# MAGIC

# COMMAND ----------

# DBTITLE 1,Top Paid Apps
# MAGIC %sql
# MAGIC SELECT App,Price FROM PlayStore_apps WHERE Type='Paid' GROUP BY App,Price ORDER BY Price DESC

# COMMAND ----------

# DBTITLE 1,TOP PAID RATING APPS
# MAGIC %sql
# MAGIC SELECT App,Rating FROM PlayStore_apps WHERE Type='Paid' GROUP BY App,Rating ORDER BY Rating DESC
