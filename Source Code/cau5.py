from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    count, avg, col, round as spark_round,
    when, isnan, isnull
)

spark = SparkSession.builder \
    .appName("Fecom_Lab_Cau5") \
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

df_reviews = read_csv("Order_Reviews.csv")

print("=" * 60)
print("PHÂN TÍCH ĐIỂM ĐÁNH GIÁ (Review_Score)")
print("=" * 60)

#  1. Kiểm tra dữ liệu gốc 
total_rows = df_reviews.count()
null_count = df_reviews.filter(
    isnull("Review_Score") | isnan(col("Review_Score").cast("double"))
).count()

print(f"\nTổng số dòng đánh giá   : {total_rows:,}")
print(f"Số dòng NULL/NaN         : {null_count:,}")

#  2. Xác định ngoại lệ: điểm nằm ngoài [1, 5] 
outlier_count = df_reviews.filter(
    col("Review_Score").isNotNull() &
    ((col("Review_Score") < 1) | (col("Review_Score") > 5))
).count()
print(f"Số dòng ngoại lệ (<1/>5) : {outlier_count:,}")

#  3. Chỉ giữ Review_Score trong [1, 5] 
df_clean = df_reviews.filter(
    col("Review_Score").isNotNull() &
    (col("Review_Score") >= 1) &
    (col("Review_Score") <= 5)
)

valid_count = df_clean.count()
print(f"Số dòng hợp lệ           : {valid_count:,}")
print(f"Tỉ lệ dữ liệu sử dụng   : {valid_count/total_rows*100:.1f}%")

#  4. Điểm trung bình tổng  
avg_score = df_clean.agg(
    spark_round(avg("Review_Score"), 2).alias("Diem_TB")
).collect()[0][0]

print(f"\nĐiểm đánh giá trung bình : {avg_score}")

#  5. Phân phối theo từng mức điểm 
print("\nPhân phối theo mức điểm đánh giá:")
print("-" * 50)

df_distribution = (
    df_clean
    .groupBy("Review_Score")
    .agg(count("Review_ID").alias("So_Luong_Danh_Gia"))
    .orderBy("Review_Score")
)

# Tính thêm tỉ lệ phần trăm
df_with_pct = df_distribution.withColumn(
    "Ty_Le_Phan_Tram",
    spark_round(col("So_Luong_Danh_Gia") / valid_count * 100, 1)
)

df_with_pct.show(truncate=False)

spark.stop()
