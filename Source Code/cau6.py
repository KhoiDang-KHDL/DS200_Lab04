from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    sum as spark_sum, count, col,
    year, to_timestamp, round as spark_round,
    coalesce, lit
)

spark = SparkSession.builder \
    .appName("Fecom_Lab_Cau6") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

DATA_DIR = "/home/khoilqd57/DS200/Lab04/data"

def read_csv(filename):
    return (
        spark.read
        .option("sep", ";")
        .option("header", "true")
        .option("inferSchema", "true")
        .option("encoding", "UTF-8")
        .csv(f"{DATA_DIR}/{filename}")
    )

df_orders   = read_csv("Orders.csv")
df_items    = read_csv("Order_Items.csv")
df_products = read_csv("Products.csv")

#  Ép kiểu timestamp & lọc năm 2024 
df_orders_2024 = df_orders \
    .withColumn(
        "Order_Purchase_Timestamp",
        to_timestamp("Order_Purchase_Timestamp", "yyyy-MM-dd HH:mm")
    ) \
    .filter(year("Order_Purchase_Timestamp") == 2024)

print(f"Số đơn hàng năm 2024: {df_orders_2024.count():,}")

#  Join: Orders_2024 → Order_Items → Products 
df_joined = (
    df_orders_2024
    .select("Order_ID")
    .join(df_items, on="Order_ID", how="inner")
    .join(
        df_products.select("Product_ID", "Product_Category_Name"),
        on="Product_ID",
        how="left"
    )
)

# Điền "Unknown" cho sản phẩm không có danh mục
df_joined = df_joined.withColumn(
    "Product_Category_Name",
    coalesce(col("Product_Category_Name"), lit("Unknown"))
)

#  Tính doanh thu = Price + Freight_Value 
df_joined = df_joined.withColumn(
    "Revenue",
    col("Price") + col("Freight_Value")
)

#  Nhóm theo danh mục 
df_result = (
    df_joined
    .groupBy("Product_Category_Name")
    .agg(
        spark_round(spark_sum("Revenue"), 2).alias("Tong_Doanh_Thu"),
        spark_round(spark_sum("Price"), 2).alias("Tong_Gia_San_Pham"),
        spark_round(spark_sum("Freight_Value"), 2).alias("Tong_Phi_Van_Chuyen"),
        count("Order_ID").alias("So_Don_Hang"),
        count("Product_ID").alias("So_San_Pham_Ban")
    )
    .orderBy(col("Tong_Doanh_Thu").desc())
)

print("=" * 80)
print("DOANH THU NĂM 2024 THEO DANH MỤC SẢN PHẨM")
print("(Doanh thu = Giá sản phẩm + Phí vận chuyển)")
print("=" * 80)
df_result.show(50, truncate=False)

# Tổng doanh thu toàn bộ năm 2024 
total_revenue = df_joined.agg(
    spark_round(spark_sum("Revenue"), 2)
).collect()[0][0]
print(f"\nTổng doanh thu năm 2024: {total_revenue:,.2f} €")
print(f"Số danh mục sản phẩm  : {df_result.count()}")

spark.stop()
