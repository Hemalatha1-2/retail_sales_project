# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze layer
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## step1: Define schema as string

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType

orders_schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("order_date", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("quantity", StringType(), True),
    StructField("unit_price", StringType(), True),
    StructField("discount", StringType(), True),
    StructField("total_amount", StringType(), True),
    StructField("payment_method", StringType(), True),
    StructField("store_location", StringType(), True),
    StructField("order_status", StringType(), True)
])

customer_schema = StructType([
    StructField("customer_id", StringType(), True),
    StructField("customer_name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("phone", StringType(), True),
    StructField("gender", StringType(), True),
    StructField("date_of_birth", StringType(), True),
    StructField("city", StringType(), True),
    StructField("state", StringType(), True),
    StructField("registration_date", StringType(), True),
    StructField("loyalty_points", StringType(), True),
    StructField("status", StringType(), True)
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## step2: read raw as csv

# COMMAND ----------

orders_bronze_df=spark.read.format('csv').option("header", "true").schema(orders_schema).load("/Volumes/retail_project/raw_data/raw_file/retail_orders_messy.csv")
customers_bronze_df=spark.read.format('csv')\
    .option("header", "true")\
    .schema(customer_schema)\
    .load("/Volumes/retail_project/raw_data/raw_file/retail_customers_messy.csv")



# COMMAND ----------

orders_bronze_df.display()
customers_bronze_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## step-3:Add Ingestion metadata

# COMMAND ----------

from pyspark.sql.functions import current_timestamp
orders_bronze_df = orders_bronze_df.withColumn("ingest_timestamp", current_timestamp())
customers_bronze_df = customers_bronze_df.withColumn("ingest_timestamp", current_timestamp())


# COMMAND ----------

# MAGIC %md
# MAGIC ## step-4:Save as delta table in Bronze

# COMMAND ----------

orders_bronze_df.write.format("delta").mode("overwrite").saveAsTable("retail_project.bronze.bronze_orders")
customers_bronze_df.write.format("delta").mode("overwrite").saveAsTable("retail_project.bronze.bronze_customers")

# COMMAND ----------

# MAGIC %md
# MAGIC ## step1: Load bronze order

# COMMAND ----------

bronze_order_df=spark.read.table("retail_project.bronze.bronze_orders")
display(bronze_order_df)


# COMMAND ----------

# MAGIC %md
# MAGIC ## step2: fix date format

# COMMAND ----------

from pyspark.sql.functions import try_to_date,col,coalesce
silver_df=bronze_order_df.withColumn(
    'order_date',
    coalesce(
        try_to_date(col('order_date'), 'yyyy-MM-dd'),
        try_to_date(col('order_date'), 'dd-MM-yyyy'),
        try_to_date(col('order_date'), 'yyyy/MM/dd'),
        try_to_date(col('order_date'), 'dd/MM/yyyy')


    )
)


# COMMAND ----------

silver_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## step3:Standardize Category Values

# COMMAND ----------

silver_df.select('category').distinct().display()

# COMMAND ----------

from pyspark.sql.functions import upper,trim,when
silver_df=silver_df.withColumn(
    "category",
    upper(trim(col("category")))
)
silver_df=silver_df.withColumn(
        'category',when(col('category')=='ELECTRONICS','ELECTRONICS').
        when(col('category')=='HOME AND LIVING','HOME & LIVING').
        when(col('category')=='FASHON','FASHION').
        otherwise(col('category')))


# COMMAND ----------

# MAGIC %md
# MAGIC ## step4: Remove Duplicates Orders

# COMMAND ----------

from pyspark.sql.functions import count,countDistinct
silver_df.select(count('order_id'),countDistinct('order_id')).display()

# COMMAND ----------

silver_df=silver_df.dropDuplicates(['order_id'])
silver_df.select(count('order_id'),countDistinct('order_id')).display()


# COMMAND ----------

# MAGIC %md
# MAGIC ### step5:Handling null values

# COMMAND ----------

from pyspark.sql.functions import when, col

silver_df = silver_df.withColumn('discount',
                                 when(col('discount').isNull(),'0').when(col('discount')=='ten','0.1').otherwise(col('discount'))
                                 
                                 )
     


# COMMAND ----------

silver_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### step6: convert discount from 5% to decimal

# COMMAND ----------

from pyspark.sql.functions import regexp_replace

silver_df = silver_df.withColumn(
    "discount",
    when(col("discount").like("5%"), 
           (regexp_replace("discount", "5%", "0.05"))
    ).when(col("discount").like("10%"), 
           (regexp_replace("discount", "10%", "0.1"))
    ).otherwise(col("discount"))
)



# COMMAND ----------

silver_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### step7:remove negative quantity

# COMMAND ----------

silver_df=silver_df.filter(col("quantity")>=0)

# COMMAND ----------

silver_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### step8: cast unit_price to decimal

# COMMAND ----------


from pyspark.sql.types import DecimalType

silver_df = silver_df.withColumn(
    "unit_price",
    col("unit_price").try_cast(DecimalType(10,2))

)
silver_df.display()


# COMMAND ----------

# MAGIC %md
# MAGIC ### step9:Recalculation Total amount

# COMMAND ----------

silver_df=silver_df.withColumn(
    "total_amount",
    col("quantity").cast("int")*col("unit_price")*(1-col("discount").cast("double"))

)

# COMMAND ----------

silver_df.display()

# COMMAND ----------

silver_df.write.format("delta").mode("overwrite").saveAsTable("retail_project.silver.silver_orders")

# COMMAND ----------


customers_bronze_df = spark.table("retail_project.bronze.bronze_customers")

display(customers_bronze_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Trim Spaces

# COMMAND ----------

from pyspark.sql.functions import trim, col

customers_df = customers_bronze_df.select(
    trim(col("customer_id")).alias("customer_id"),
    trim(col("customer_name")).alias("customer_name"),
    trim(col("email")).alias("email"),
    trim(col("phone")).alias("phone"),
    trim(col("gender")).alias("gender"),
    trim(col("date_of_birth")).alias("date_of_birth"),
    trim(col("city")).alias("city"),
    trim(col("state")).alias("state"),
    trim(col("registration_date")).alias("registration_date"),
    trim(col("loyalty_points")).alias("loyalty_points"),
    trim(col("status")).alias("status"),
    col("ingest_timestamp")
)
display(customers_df)


# COMMAND ----------

# MAGIC %md
# MAGIC ### remove duplicate customers

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, desc

window_spec = Window.partitionBy("customer_id") \
                    .orderBy(desc("ingest_timestamp"))

customers_df = customers_df.withColumn(
    "row_num",
    row_number().over(window_spec)
)

customers_df = customers_df.filter("row_num = 1") \
                           .drop("row_num")

customers_df.display()
     

# COMMAND ----------

# MAGIC %md
# MAGIC ### fix  and Standardize status

# COMMAND ----------

from pyspark.sql.functions import upper, when

customers_df = customers_df.withColumn(
    "status",
    upper(col("status"))
)

customers_df = customers_df.withColumn(
    "status",
    when(col("status").isin("ACTIVE", "INACTIVE"), col("status"))
    .otherwise("UNKNOWN")
)

customers_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Convert loyality_points to integers

# COMMAND ----------

from pyspark.sql.functions import regexp_replace

customers_df = customers_df.withColumn(
    "loyalty_points",
    regexp_replace(col("loyalty_points"), "[^0-9]", "")
)

customers_df = customers_df.withColumn(
    "loyalty_points",
    col("loyalty_points").try_cast("int")
)
     

customers_df.display()

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC ### valid Email format

# COMMAND ----------

customers_df = customers_df.withColumn(
    "email_valid",
    col("email").rlike("^[A-Za-z0-9+_.-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$")
)

# Example: meenadas@email.com - valid, karansingh@email - invalid

# customers_df.select("email", "email_valid").display()

customers_df = customers_df.filter(col("email_valid") == True)

# COMMAND ----------

customers_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###  Fix Date Formats
# MAGIC

# COMMAND ----------


from pyspark.sql.functions import to_date, coalesce

customers_df = customers_df.withColumn(
    "dob_parsed",
    coalesce(
            try_to_date(col('date_of_birth'),'yyyy-MM-dd'),
            try_to_date(col('date_of_birth'),'dd-MM-yyyy'),
            try_to_date(col('date_of_birth'),'yyyy/MM/dd'),
            try_to_date(col('date_of_birth'),'dd/MM/yyyy')
        )
)

customers_df = customers_df.withColumn(
    "registration_parsed",
    coalesce(
            try_to_date(col('registration_date'),'yyyy-MM-dd'),
            try_to_date(col('registration_date'),'dd-MM-yyyy'),
            try_to_date(col('registration_date'),'yyyy/MM/dd'),
            try_to_date(col('registration_date'),'dd/MM/yyyy')
        )
)

customers_df.display()

# COMMAND ----------

customers_df = customers_df.drop("date_of_birth", "registration_date") \
                           .withColumnRenamed("dob_parsed", "date_of_birth") \
                           .withColumnRenamed("registration_parsed", "registration_date")
     

customers_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Standardize Gender

# COMMAND ----------

customers_df = customers_df.withColumn(
    "gender",
    upper(col("gender"))
)

customers_df = customers_df.withColumn(
    "gender",
    when(col("gender") == "MALE", "M")
    .when(col("gender") == "FEMALE", "F")
    .otherwise("U")
)
     

# COMMAND ----------

customers_df.write.format("delta").mode("overwrite").saveAsTable("retail_project.silver.silver_customers")
     

# COMMAND ----------

# MAGIC %md
# MAGIC ### Load silver table

# COMMAND ----------

customers_df=spark.read.table("retail_project.silver.silver_customers")
orders_df=spark.read.table("retail_project.silver.silver_orders")
customers_df.display()
orders_df.display()


# COMMAND ----------

# MAGIC %md
# MAGIC ### create Customer Dimension

# COMMAND ----------

dim_Customers=customers_df.select("customer_id",
                                  "customer_name",
                                  "email",
                                  "city",
                                  "state",
                                  "loyalty_points",
                                  "status"
                                  )
dim_Customers.display()

# COMMAND ----------

dim_Customers.write.format("delta").mode("overwrite").saveAsTable("retail_project.gold.dim_customers")

# COMMAND ----------

# MAGIC %md
# MAGIC ### create fact sales table

# COMMAND ----------


fact_sales = orders_df.join(
    customers_df,
    orders_df.customer_id == customers_df.customer_id,
    "left"
).select(
    orders_df.order_id,
    orders_df.order_date,
    orders_df.customer_id,
    customers_df.customer_name,
    orders_df.product_id,
    orders_df.product_name,
    orders_df.category,
    orders_df.quantity,
    orders_df.unit_price,
    orders_df.discount,
    orders_df.total_amount,
    customers_df.city,
    customers_df.state,
    customers_df.gender,
    customers_df.loyalty_points
)
from pyspark.sql.functions import year , month , dayofmonth

order_enriched = fact_sales.\
    withColumn("Year",year("order_date")).\
    withColumn("Month",month("order_date")).\
    withColumn("Day",dayofmonth("order_date"))

order_enriched.display()


     

# COMMAND ----------

from pyspark.sql.functions import sum, countDistinct, avg, min,max

gold_df = order_enriched.groupBy(
    "product_id",
    "product_name",
    "customer_id",
    "customer_name",
    "category",
    "Year",
    "Month",
    "order_date",
    "gender",
    "city",
    "state",
    "loyalty_points"
).agg(
    sum("total_amount").alias("Total_revenue"),
    sum("quantity").alias("Total_quantity"),
    countDistinct("order_id").alias("Total_orders"),
    avg("total_amount").alias("Avg_revenue"),
    avg("quantity").alias("Avg_quantity"),
    avg("loyalty_points").alias("Avg_loyalty_points"),
    min("unit_price").alias("Min_price"),
    max("unit_price").alias("Max_price")
)
gold_df.display()
     

# COMMAND ----------

gold_df.write.format('delta').mode('overwrite').saveAsTable('retail_project.gold.gold_fact_Sales')
     

# COMMAND ----------

# MAGIC %md
# MAGIC