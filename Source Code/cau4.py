from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    count, col, year, month,
    to_timestamp
)

spark = SparkSession.builder \
    .appName("Fecom_Lab_Cau4") \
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

df_orders = read_csv("Orders.csv")

#  Ép kiểu cột thời gian 
df_orders = df_orders.withColumn(
    "Order_Purchase_Timestamp",
    to_timestamp("Order_Purchase_Timestamp", "yyyy-MM-dd HH:mm")
)

#  Trích xuất năm & tháng 
df_with_date = df_orders \
    .withColumn("Nam",   year("Order_Purchase_Timestamp")) \
    .withColumn("Thang", month("Order_Purchase_Timestamp"))

#  Lọc bỏ dòng NULL (timestamp không hợp lệ) 
df_with_date = df_with_date.filter(col("Nam").isNotNull())

#  Nhóm & đếm 
df_result = (
    df_with_date
    .groupBy("Nam", "Thang")
    .agg(count("Order_ID").alias("So_Don_Hang"))
    .orderBy(
        col("Nam").asc(),       # năm tăng dần
        col("Thang").desc()     # tháng giảm dần
    )
)

print("=" * 60)
print("SỐ LƯỢNG ĐƠN HÀNG THEO NĂM & THÁNG")
print("(Năm tăng dần, Tháng giảm dần trong cùng năm)")
print("=" * 60)
df_result.show(50, truncate=False)

#  Tổng hợp theo năm 
print("\nTổng hợp theo Năm:")
df_orders.withColumn("Nam", year(
    to_timestamp("Order_Purchase_Timestamp", "yyyy-MM-dd HH:mm")
)) \
.filter(col("Nam").isNotNull()) \
.groupBy("Nam") \
.agg(count("Order_ID").alias("Tong_Don_Hang")) \
.orderBy("Nam") \
.show()

spark.stop()
