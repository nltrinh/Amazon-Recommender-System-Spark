import os
import sys
import shutil

# --- CẤU HÌNH MÔI TRƯỜNG ---
current_python = sys.executable
os.environ["PYSPARK_PYTHON"] = current_python
os.environ["PYSPARK_DRIVER_PYTHON"] = current_python

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, explode, struct, collect_list
from pyspark.ml.recommendation import ALS
from pyspark.ml.feature import StringIndexer, IndexToString
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml import Pipeline

# --- CẤU HÌNH KẾT NỐI ---
jar_path = (
    "file:///C:/spark/jars/mongo-spark-connector_2.12-10.2.0.jar,"
    "file:///C:/spark/jars/bson-4.11.1.jar,"
    "file:///C:/spark/jars/mongodb-driver-core-4.11.1.jar,"
    "file:///C:/spark/jars/mongodb-driver-sync-4.11.1.jar"
)

MONGO_URI = "mongodb://localhost:27017/amazon_bigdata_v2"
TEMP_DIR = "C:/spark_temp" 

# Xóa temp cũ để tránh đầy ổ cứng
if os.path.exists(TEMP_DIR):
    try: shutil.rmtree(TEMP_DIR)
    except: pass
os.makedirs(TEMP_DIR, exist_ok=True)

print(f"⏳ Đang khởi tạo Spark Session cho AI Training...")
spark = SparkSession.builder \
    .appName("Amazon_Step3_Training") \
    .master("local[*]") \
    .config("spark.jars", jar_path) \
    .config("spark.mongodb.write.connection.uri", MONGO_URI) \
    .config("spark.mongodb.read.connection.uri", MONGO_URI) \
    .config("spark.driver.memory", "6g") \
    .config("spark.sql.shuffle.partitions", "20") \
    .config("spark.local.dir", TEMP_DIR) \
    .getOrCreate()

print("✅ Spark AI đã sẵn sàng!")

def train_model():
    # 1. LOAD DỮ LIỆU
    print("\n[1/5] Đang đọc dữ liệu Reviews sạch...")
    df_reviews = spark.read.format("mongodb").option("collection", "reviews").load()
    
    # 2. XỬ LÝ DỮ LIỆU (String -> Integer)
    print("[2/5] Đang chuyển đổi ID sang số (Indexing)...")
    
    indexer_user = StringIndexer(inputCol="reviewerID", outputCol="user_index")
    indexer_item = StringIndexer(inputCol="asin", outputCol="item_index")
    
    # Fit indexer để tạo bảng map
    indexer_user_model = indexer_user.fit(df_reviews)
    indexer_item_model = indexer_item.fit(df_reviews)
    
    # Biến đổi dữ liệu
    df_indexed = indexer_item_model.transform(indexer_user_model.transform(df_reviews))
    
    # Chia tập Train/Test
    (training, test) = df_indexed.randomSplit([0.8, 0.2], seed=42)
    
    # 3. HUẤN LUYỆN MODEL (ALS)
    print("\n[3/5] Đang huấn luyện Model ALS (Có thể mất vài phút)...")
    als = ALS(
        maxIter=10,             
        regParam=0.1,           
        rank=10,                
        userCol="user_index",
        itemCol="item_index",
        ratingCol="overall",
        coldStartStrategy="drop",
        nonnegative=True
    )
    
    model = als.fit(training)
    print("✅ Huấn luyện xong!")

    # Đánh giá Model
    predictions = model.transform(test)
    evaluator = RegressionEvaluator(metricName="rmse", labelCol="overall", predictionCol="prediction")
    rmse = evaluator.evaluate(predictions)
    print(f"📊 ĐỘ CHÍNH XÁC (RMSE): {rmse:.4f}")

    # ==========================================================
    # [MỚI] 4. LƯU MODEL RA Ổ CỨNG (Để Notebook dùng lại)
    # ==========================================================
    print("\n[4/5] Đang lưu Model xuống đĩa (Checkpoint)...")
    model_save_path = "data/checkpoints/als_model_v1"
    
    # Lưu model (Ghi đè nếu đã có)
    try:
        model.write().overwrite().save(model_save_path)
        print(f"💾 Đã lưu Model thành công tại: {model_save_path}")
        print("   (Bây giờ Notebook có thể load model này để ra kết quả giống hệt Web App)")
    except Exception as e:
        print(f"⚠️ Không thể lưu model: {e}")

    # ==========================================================
    # 5. TẠO GỢI Ý & LƯU VÀO MONGODB (Cho Web App)
    # ==========================================================
    print("\n[5/5] Đang tạo 50 gợi ý cho TẤT CẢ User (Batch Processing)...")
    
    user_recs = model.recommendForAllUsers(50)
    
    # Map ngược từ Số về Chuỗi
    converter_user = IndexToString(inputCol="user_index", outputCol="reviewerID", labels=indexer_user_model.labels)
    recs_with_user_id = converter_user.transform(user_recs)

    recs_exploded = recs_with_user_id.select(
        col("reviewerID"), 
        explode(col("recommendations")).alias("rec")
    ).select(
        col("reviewerID"),
        col("rec.item_index"),
        col("rec.rating").alias("score")
    )
    
    converter_item = IndexToString(inputCol="item_index", outputCol="asin", labels=indexer_item_model.labels)
    recs_final_long = converter_item.transform(recs_exploded)
    
    recs_final_grouped = recs_final_long.groupBy("reviewerID").agg(
        collect_list(struct(col("asin"), col("score"))).alias("recommendations")
    )

    print("   -> Đang lưu kết quả gợi ý vào MongoDB collection 'recommendations'...")
    recs_final_grouped.write.format("mongodb") \
        .option("collection", "recommendations") \
        .mode("overwrite") \
        .save()
    
    print("\n🎉🎉🎉 HOÀN TẤT TOÀN BỘ!")

if __name__ == "__main__":
    train_model()
    spark.stop()