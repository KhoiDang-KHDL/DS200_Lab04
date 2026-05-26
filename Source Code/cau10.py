from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    sum as spark_sum, count, countDistinct,
    avg, col, round as spark_round,
    dense_rank, percent_rank
)
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .appName("Fecom_Lab_Cau10") \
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

df_items    = read_csv("Order_Items.csv")
df_orders   = read_csv("Orders.csv")
df_reviews  = read_csv("Order_Reviews.csv")

#  Làm sạch reviews 
df_reviews_clean = df_reviews.filter(
    col("Review_Score").isNotNull() &
    (col("Review_Score") >= 1) &
    (col("Review_Score") <= 5)
)

#  Chỉ tính đơn hàng đã giao thành công 
df_delivered = df_orders.filter(
    col("Order_Status") == "delivered"
).select("Order_ID")

df_items_delivered = df_items.join(df_delivered, on="Order_ID", how="inner")

#  Tổng hợp thống kê theo Seller 
df_seller_stats = (
    df_items_delivered
    .groupBy("Seller_ID")
    .agg(
        spark_round(spark_sum(col("Price") + col("Freight_Value")), 2)
            .alias("Tong_Doanh_Thu"),
        spark_round(spark_sum("Price"), 2)
            .alias("Tong_Gia_SP"),
        spark_round(spark_sum("Freight_Value"), 2)
            .alias("Tong_Phi_Ship"),
        countDistinct("Order_ID").alias("So_Don_Hang"),
        count("Order_Item_ID").alias("So_San_Pham_Ban"),
        spark_round(avg("Price"), 2).alias("Gia_TB_Moi_SP"),
    )
)

#  Join với reviews để lấy điểm đánh giá TB 
df_seller_review = (
    df_items
    .join(df_reviews_clean.select("Order_ID", "Review_Score"), on="Order_ID", how="left")
    .groupBy("Seller_ID")
    .agg(
        spark_round(avg("Review_Score"), 2).alias("Diem_Danh_Gia_TB"),
        count("Review_Score").alias("So_Danh_Gia")
    )
)

df_seller_full = df_seller_stats.join(df_seller_review, on="Seller_ID", how="left")

#  Xếp hạng theo từng tiêu chí 
window_revenue  = Window.orderBy(col("Tong_Doanh_Thu").desc())
window_orders   = Window.orderBy(col("So_Don_Hang").desc())

df_ranked = df_seller_full \
    .withColumn("Hang_Doanh_Thu", dense_rank().over(window_revenue)) \
    .withColumn("Hang_Don_Hang",  dense_rank().over(window_orders)) \
    .withColumn(
        "Hang_Tong_Hop",
        (col("Hang_Doanh_Thu") + col("Hang_Don_Hang")) / 2
    ) \
    .orderBy("Hang_Tong_Hop")

#  Hiển thị Top 20 
print("=" * 100)
print("XẾP HẠNG TOP 20 SELLER THEO DOANH THU & SỐ ĐƠN HÀNG")
print("(Chỉ tính đơn hàng đã giao thành công)")
print("=" * 100)

df_ranked.select(
    "Hang_Doanh_Thu",
    "Hang_Don_Hang",
    "Seller_ID",
    "Tong_Doanh_Thu",
    "So_Don_Hang",
    "So_San_Pham_Ban",
    "Gia_TB_Moi_SP",
    "Diem_Danh_Gia_TB",
    "So_Danh_Gia"
).show(20, truncate=False)

#  Tóm tắt 
print("\nTHỐNG KÊ TỔNG QUÁT VỀ SELLER:")
df_seller_full.agg(
    count("Seller_ID").alias("Tong_So_Seller"),
    spark_round(avg("Tong_Doanh_Thu"), 2).alias("Doanh_Thu_TB"),
    spark_round(avg("So_Don_Hang"), 1).alias("Don_Hang_TB"),
    spark_round(avg("Diem_Danh_Gia_TB"), 2).alias("Diem_TB")
).show(truncate=False)

#  Phân nhóm seller theo doanh thu 
print("\nPhân nhóm Seller theo Doanh thu:")
from pyspark.sql.functions import when

df_tier = df_seller_full.withColumn(
    "Nhom_Seller",
    when(col("Tong_Doanh_Thu") >= 10000, " (≥10k)")
    .when(col("Tong_Doanh_Thu") >= 5000,  "(5k-10k)")
    .when(col("Tong_Doanh_Thu") >= 1000,  "(1k-5k)")
    .otherwise(" (<1k)")
)

df_tier.groupBy("Nhom_Seller") \
    .agg(
        count("Seller_ID").alias("So_Seller"),
        spark_round(avg("Tong_Doanh_Thu"), 2).alias("Doanh_Thu_TB"),
        spark_round(avg("So_Don_Hang"), 1).alias("Don_Hang_TB")
    ) \
    .orderBy(col("Doanh_Thu_TB").desc()) \
    .show(truncate=False)

spark.stop()
