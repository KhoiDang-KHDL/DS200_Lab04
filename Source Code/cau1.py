from pyspark.sql import SparkSession

#  Khởi tạo SparkSession 
spark = SparkSession.builder \
    .appName("Fecom_Lab_Cau1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

DATA_DIR = "/home/khoilqd57/DS200/Lab04/data" 

def read_csv(filename):
    """Đọc file CSV phân cách bởi ';', tự suy kiểu dữ liệu, bỏ BOM."""
    return (
        spark.read
        .option("sep", ";")           # delimiter là dấu chấm phẩy
        .option("header", "true")     # dòng đầu là tên cột
        .option("inferSchema", "true") # tự suy ra kiểu dữ liệu
        .option("encoding", "UTF-8")  # xử lý BOM ký tự
        .csv(f"{DATA_DIR}/{filename}")
    )

print("=" * 60)
print("Orders...")
df_orders = read_csv("Orders.csv")
df_orders.printSchema()
print(f"Số dòng: {df_orders.count():,}")

print("=" * 60)
print("Customer_List...")
df_customers = read_csv("Customer_List.csv")
df_customers.printSchema()
print(f"Số dòng: {df_customers.count():,}")

print("=" * 60)
print(" Order_Items...")
df_items = read_csv("Order_Items.csv")
df_items.printSchema()
print(f"Số dòng: {df_items.count():,}")

print("=" * 60)
print("Products...")
df_products = read_csv("Products.csv")
df_products.printSchema()
print(f"Số dòng: {df_products.count():,}")

print("=" * 60)
print("Order_Reviews...")
df_reviews = read_csv("Order_Reviews.csv")
df_reviews.printSchema()
print(f"Số dòng: {df_reviews.count():,}")

print("=" * 60)
print("\nXem mẫu bảng Orders:")
df_orders.show(5, truncate=False)

spark.stop()
