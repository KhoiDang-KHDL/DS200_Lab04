from pyspark.sql import SparkSession
from pyspark.sql.functions import countDistinct, count

spark = SparkSession.builder \
    .appName("Fecom_Lab_Cau2") \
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
df_items     = read_csv("Order_Items.csv")

print("=" * 60)
print("THỐNG KÊ TỔNG QUAN FECOM INC.")
print("=" * 60)

#  Tổng số đơn hàng (đếm Order_ID phân biệt trong bảng Orders) 
total_orders = df_orders.select(countDistinct("Order_ID")).collect()[0][0]

#  Tổng số khách hàng (đếm Customer_Trx_ID phân biệt) 
total_customers = df_customers.select(countDistinct("Customer_Trx_ID")).collect()[0][0]

#  Tổng số người bán (đếm Seller_ID phân biệt trong Order_Items) 
total_sellers = df_items.select(countDistinct("Seller_ID")).collect()[0][0]

print(f"\n{'Chỉ số':<30} {'Giá trị':>15}")
print("-" * 45)
print(f"{'Tổng số đơn hàng':<30} {total_orders:>15,}")
print(f"{'Tổng số khách hàng':<30} {total_customers:>15,}")
print(f"{'Tổng số người bán':<30} {total_sellers:>15,}")
print("=" * 45)

spark.stop()
