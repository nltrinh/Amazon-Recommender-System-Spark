import os
import sys
import shutil
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_replace, when, count, desc, lit, first
from pyspark.sql.types import StringType

# --- CẤU HÌNH MÔI TRƯỜNG ---
current_python = sys.executable
os.environ["PYSPARK_PYTHON"] = current_python
os.environ["PYSPARK_DRIVER_PYTHON"] = current_python

# --- CẤU HÌNH KẾT NỐI ---
jar_path = (
    "file:///C:/spark/jars/mongo-spark-connector_2.12-10.2.0.jar,"
    "file:///C:/spark/jars/bson-4.11.1.jar,"
    "file:///C:/spark/jars/mongodb-driver-core-4.11.1.jar,"
    "file:///C:/spark/jars/mongodb-driver-sync-4.11.1.jar"
)

MONGO_URI = "mongodb://localhost:27017/amazon_bigdata_v2"
TEMP_DIR = "C:/spark_temp"

if os.path.exists(TEMP_DIR):
    try: shutil.rmtree(TEMP_DIR)
    except: pass
os.makedirs(TEMP_DIR, exist_ok=True)

print(f"⏳ Đang khởi tạo Spark Session (Temp dir: {TEMP_DIR})...")

spark = SparkSession.builder \
    .appName("Amazon_Step2_ETL_Enhanced") \
    .master("local[*]") \
    .config("spark.jars", jar_path) \
    .config("spark.mongodb.write.connection.uri", MONGO_URI) \
    .config("spark.mongodb.read.connection.uri", MONGO_URI) \
    .config("spark.driver.memory", "4g") \
    .config("spark.sql.caseSensitive", "true") \
    .config("spark.local.dir", TEMP_DIR) \
    .config("spark.sql.shuffle.partitions", "10") \
    .getOrCreate()

print("✅ Spark ETL đã sẵn sàng!")

def process_etl():
    # ==========================================
    # 1. XỬ LÝ SẢN PHẨM (METADATA)
    # ==========================================
    print("\n[1/3] Đang xử lý Products (Metadata)...")
    df_meta = spark.read.format("mongodb").option("collection", "raw_metadata").load()
    existing_cols = df_meta.columns
    
    # Logic chọn cột (Giữ nguyên như cũ)
    if "imUrl" in existing_cols: img_col = col("imUrl")
    elif "imageURLHighRes" in existing_cols: img_col = col("imageURLHighRes").getItem(0)
    else: img_col = lit("https://via.placeholder.com/150")

    if "categories" in existing_cols: cat_col = col("categories").getItem(0).getItem(0)
    else: cat_col = lit("Sports & Outdoors")

    if "price" in existing_cols: price_col = regexp_replace(col("price"), "[^0-9.]", "").cast("float")
    else: price_col = lit(0.0)

    brand_col = col("brand") if "brand" in existing_cols else lit("Unknown")

    df_products_clean = df_meta.filter(col("title").isNotNull()) \
        .select(
            col("asin"),
            col("title"),
            price_col.alias("price"),
            img_col.alias("image"),
            brand_col.alias("brand"),
            cat_col.alias("category")
        ).na.fill({"price": 0.0, "brand": "Unknown", "category": "General", "image": "https://via.placeholder.com/150"})

    print(f"   -> Lưu {df_products_clean.count()} sản phẩm sạch vào collection 'products'...")
    df_products_clean.write.format("mongodb").option("collection", "products").mode("overwrite").save()

    # ==========================================
    # 2. XỬ LÝ REVIEWS & DATA ANALYTICS
    # ==========================================
    print("\n[2/3] Đang xử lý Reviews và tạo thống kê...")
    df_reviews = spark.read.format("mongodb").option("collection", "raw_reviews").load()
    
    # --- [MỚI] THÊM CỘT REVIEWER NAME VÀO DATAFRAME SẠCH ---
    # Kiểm tra xem có cột tên không, nếu không thì gán mặc định
    cols = df_reviews.columns
    name_col = col("reviewerName") if "reviewerName" in cols else lit("Amazon Customer")

    df_reviews_clean = df_reviews.select(
        col("reviewerID"), 
        name_col.alias("reviewerName"), # Giữ lại tên
        col("asin"), 
        col("overall").cast("float"),
        col("unixReviewTime")
    )

    # --- TÍNH TOÁN CHO DASHBOARD ---
    df_joined = df_reviews_clean.join(df_products_clean, "asin", "inner")
    
    top_brands = df_joined.groupBy("brand").count().orderBy(desc("count")).limit(10)
    top_brands.write.format("mongodb").option("collection", "stats_top_brands").mode("overwrite").save()
    
    rating_dist = df_reviews_clean.groupBy("overall").count().orderBy("overall")
    rating_dist.write.format("mongodb").option("collection", "stats_rating_dist").mode("overwrite").save()

    print("   -> Lưu Reviews sạch vào collection 'reviews'...")
    df_reviews_clean.write.format("mongodb").option("collection", "reviews").mode("overwrite").save()

    # ==========================================
    # 3. TẠO THÔNG TIN USER (USER PROFILE) - [QUAN TRỌNG]
    # ==========================================
    print("\n[3/3] Tạo danh sách User Profile (Có tên thật)...")
    
    # Gom nhóm theo ID:
    # - count: Đếm số review
    # - first: Lấy tên đầu tiên tìm thấy (ignorenulls=True để tránh lấy phải dòng tên bị null)
    df_users = df_reviews_clean.groupBy("reviewerID").agg(
        count("asin").alias("review_count"),
        first("reviewerName", ignorenulls=True).alias("name") 
    ).orderBy(desc("review_count"))
    
    # Xử lý trường hợp tên vẫn bị Null sau khi gom nhóm
    df_users = df_users.na.fill({"name": "Amazon User"})

    print(f"   -> Lưu {df_users.count()} user profile vào collection 'users'...")
    df_users.write.format("mongodb").option("collection", "users").mode("overwrite").save()
    
    print("\n🎉🎉🎉 HOÀN TẤT BƯỚC 3: User Profile đã có tên thật!")

if __name__ == "__main__":
    process_etl()
    spark.stop()