from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    count, avg, col, round as spark_round,
    coalesce, lit, dense_rank
)
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .appName("Fecom_Lab_Cau7") \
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
df_products = read_csv("Products.csv")
df_reviews  = read_csv("Order_Reviews.csv")

#  chỉ giữ điểm hợp lệ [1, 5] 
df_reviews_clean = df_reviews.filter(
    col("Review_Score").isNotNull() &
    (col("Review_Score") >= 1) &
    (col("Review_Score") <= 5)
)

#  Số lượng bán ra theo sản phẩm 
df_sales = (
    df_items
    .groupBy("Product_ID")
    .agg(
        count("Order_Item_ID").alias("So_Luong_Ban"),
        count("Order_ID").alias("So_Don_Hang")
    )
)

#  Điểm đánh giá TB theo đơn hàng, sau đó theo sản phẩm 
# Bước 1: Join items với reviews qua Order_ID
df_item_review = df_items.join(
    df_reviews_clean.select("Order_ID", "Review_Score"),
    on="Order_ID",
    how="left"
)

# Bước 2: Tính điểm TB theo Product_ID
df_avg_score = (
    df_item_review
    .groupBy("Product_ID")
    .agg(
        spark_round(avg("Review_Score"), 2).alias("Diem_Danh_Gia_TB"),
        count("Review_Score").alias("So_Danh_Gia")
    )
)

#  Kết hợp: sales + avg_score + thông tin sản phẩm 
df_result = (
    df_sales
    .join(df_avg_score, on="Product_ID", how="left")
    .join(
        df_products.select("Product_ID", "Product_Category_Name"),
        on="Product_ID",
        how="left"
    )
)

df_result = df_result.withColumn(
    "Product_Category_Name",
    coalesce(col("Product_Category_Name"), lit("Unknown"))
)

#  Thêm cột xếp hạng theo số lượng bán 
window_rank = Window.orderBy(col("So_Luong_Ban").desc())
df_result = df_result.withColumn(
    "Hang",
    dense_rank().over(window_rank)
)

#  Sắp xếp theo số lượng bán giảm dần 
df_result = df_result.orderBy(col("So_Luong_Ban").desc())

print("=" * 80)
print("TOP 20 SẢN PHẨM BÁN CHẠY NHẤT & ĐIỂM ĐÁNH GIÁ TRUNG BÌNH")
print("=" * 80)
df_result.select(
    "Hang", "Product_ID", "Product_Category_Name",
    "So_Luong_Ban", "So_Don_Hang",
    "Diem_Danh_Gia_TB", "So_Danh_Gia"
).show(20, truncate=False)

#  Sản phẩm bán chạy nhất 
top1 = df_result.first()
print("\n SẢN PHẨM BÁN CHẠY NHẤT:")
print(f"   Product_ID      : {top1['Product_ID']}")
print(f"   Danh mục        : {top1['Product_Category_Name']}")
print(f"   Số lượng bán    : {top1['So_Luong_Ban']:,}")
print(f"   Điểm đánh giá TB: {top1['Diem_Danh_Gia_TB']}")

#  Tổng số sản phẩm 
print(f"\nTổng số sản phẩm khác nhau: {df_result.count():,}")

#  Thống kê theo danh mục: top 10 danh mục bán chạy nhất 
print("\nTop 10 danh mục bán chạy nhất:")
df_result.groupBy("Product_Category_Name") \
    .agg(
        count("Product_ID").alias("So_San_Pham"),
        spark_round(avg("So_Luong_Ban"), 0).alias("TB_SL_Ban_Moi_SP"),
        spark_round(avg("Diem_Danh_Gia_TB"), 2).alias("Diem_TB_Danh_Muc")
    ) \
    .orderBy(col("So_San_Pham").desc()) \
    .show(10, truncate=False)

spark.stop()
