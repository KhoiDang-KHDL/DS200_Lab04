from pyspark.sql import SparkSession
from pyspark.sql.functions import count, col

spark = SparkSession.builder \
    .appName("Fecom_Lab_Cau3") \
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

df_orders    = read_csv("Orders.csv")
df_customers = read_csv("Customer_List.csv")

#  Join Orders ↔ Customers để lấy thông tin quốc gia 
# Mỗi đơn hàng sẽ được gắn quốc gia của khách hàng
df_joined = df_orders.join(
    df_customers.select("Customer_Trx_ID", "Customer_Country", "Customer_Country_Code"),
    on="Customer_Trx_ID",
    how="left"
)

#  Đếm đơn hàng theo quốc gia, sắp xếp giảm dần 
df_result = (
    df_joined
    .groupBy("Customer_Country_Code", "Customer_Country")
    .agg(count("Order_ID").alias("So_Don_Hang"))
    .orderBy(col("So_Don_Hang").desc())
)

print("=" * 60)
print("SỐ LƯỢNG ĐƠN HÀNG THEO QUỐC GIA (giảm dần)")
print("=" * 60)
df_result.show(50, truncate=False)

#  Tổng số quốc gia có đơn hàng 
print(f"Tổng số quốc gia: {df_result.count()}")

spark.stop()
