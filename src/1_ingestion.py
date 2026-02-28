import os
import sys

# --- 1. CẤU HÌNH MÔI TRƯỜNG ---
current_python = sys.executable
os.environ["PYSPARK_PYTHON"] = current_python
os.environ["PYSPARK_DRIVER_PYTHON"] = current_python

from pyspark.sql import SparkSession

# --- 2. CẤU HÌNH KẾT NỐI ---
jar_path = (
    "file:///C:/spark/jars/mongo-spark-connector_2.12-10.2.0.jar,"
    "file:///C:/spark/jars/bson-4.11.1.jar,"
    "file:///C:/spark/jars/mongodb-driver-core-4.11.1.jar,"
    "file:///C:/spark/jars/mongodb-driver-sync-4.11.1.jar"
)

MONGO_URI = "mongodb://localhost:27017/amazon_bigdata_v2"

print("⏳ Đang khởi tạo Spark Session (Fix lỗi 'style' column)...")

spark = SparkSession.builder \
    .appName("Amazon_Ingestion_Fixed") \
    .master("local[*]") \
    .config("spark.jars", jar_path) \
    .config("spark.mongodb.write.connection.uri", MONGO_URI) \
    .config("spark.mongodb.read.connection.uri", MONGO_URI) \
    .config("spark.driver.memory", "4g") \
    .config("spark.sql.caseSensitive", "true") \
    .getOrCreate()
    # ^^^ DÒNG QUAN TRỌNG: .config("spark.sql.caseSensitive", "true")
    # Giúp Spark phân biệt 'style' và 'Style' để không bị báo lỗi trùng cột.

print("✅ Spark đã sẵn sàng!")

def ingest_data():
    path_reviews = "data/raw/Sports_and_Outdoors_5.json.gz"
    path_meta = "data/raw/meta_Sports_and_Outdoors.json.gz"

    # --- 1. REVIEWS ---
    print(f"\n[1/2] Đang đọc file Review: {path_reviews}")
    if os.path.exists(path_reviews):
        try:
            # Đọc với mode PERMISSIVE để tự động xử lý các dòng lỗi định dạng nếu có
            df_reviews = spark.read.option("mode", "PERMISSIVE").json(path_reviews)
            
            print(f"   -> Tìm thấy {df_reviews.count()} dòng reviews.")
            print("   -> Đang ghi vào MongoDB (raw_reviews)...")
            
            df_reviews.write \
                .format("mongodb") \
                .option("collection", "raw_reviews") \
                .mode("overwrite") \
                .save()
            print("✅ Đã ghi xong Reviews.")
        except Exception as e:
            print(f"❌ Lỗi khi đọc Reviews: {e}")
    else:
        print("❌ Không tìm thấy file Reviews!")

    # --- 2. METADATA ---
    print(f"\n[2/2] Đang đọc file Metadata: {path_meta}")
    if os.path.exists(path_meta):
        try:
            # Metadata Amazon rất lộn xộn, bắt buộc dùng mode PERMISSIVE
            df_meta = spark.read.option("mode", "PERMISSIVE").json(path_meta)
            
            # Chỉ lấy các cột cần thiết để tránh lỗi các cột rác (như feature engineering columns)
            # Lưu ý: 'image' có thể nằm trong imageURLHighRes hoặc imUrl
            target_cols = ["asin", "title", "price", "imUrl", "imageURLHighRes", "brand", "description", "categories", "related"]
            
            # Lọc chỉ lấy các cột thực sự tồn tại trong file
            available_cols = [c for c in target_cols if c in df_meta.columns]
            
            df_meta_clean = df_meta.select(*available_cols)
            print(f"   -> Tìm thấy {df_meta_clean.count()} sản phẩm.")

            print("   -> Đang ghi vào MongoDB (raw_metadata)...")
            df_meta_clean.write \
                .format("mongodb") \
                .option("collection", "raw_metadata") \
                .mode("overwrite") \
                .save()
            print("✅ Đã ghi xong Metadata.")
        except Exception as e:
            print(f"❌ Lỗi khi đọc Metadata: {e}")
    else:
        print("❌ Không tìm thấy file Metadata!")

if __name__ == "__main__":
    ingest_data()
    spark.stop()