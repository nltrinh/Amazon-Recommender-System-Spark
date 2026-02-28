# Amazon Product Recommendation System 🛒

## 📖 Giới thiệu
Hệ thống gợi ý sản phẩm (Recommender System) được xây dựng trên nền tảng Big Data, sử dụng **Apache Spark** để xử lý dữ liệu quy mô lớn (hơn 3 triệu bản ghi) và **MongoDB** để lưu trữ phi cấu trúc. Hệ thống áp dụng thuật toán **ALS (Alternating Least Squares)** để cá nhân hóa gợi ý cho người dùng dựa trên lịch sử hành vi.

Dự án này mô phỏng trọn vẹn quy trình của một kỹ sư dữ liệu: **ETL -> Data Lake -> Data Warehouse -> Machine Learning -> Web Application**.

---

## 🚀 Tính năng nổi bật
*   **Big Data Pipeline:** Quy trình tự động hóa từ dữ liệu thô (Raw JSON) đến dữ liệu sạch và mô hình.
*   **Gợi ý Cá nhân hóa (Personalization):** Sử dụng Machine Learning (ALS) để dự đoán sở thích người dùng với độ chính xác cao (**RMSE: 0.67**).
*   **Xử lý "Cold Start":** Tự động phát hiện người dùng mới và chuyển sang chế độ gợi ý sản phẩm phổ biến (Trending).
*   **Cơ chế Lọc trùng (Discovery Mode):** Áp dụng thuật toán Anti-Join để loại bỏ các sản phẩm khách đã mua khỏi danh sách gợi ý, khuyến khích khám phá sản phẩm mới.
*   **Web Dashboard:** Giao diện Dark Mode chuyên nghiệp, tích hợp biểu đồ thống kê và tính năng đánh giá sản phẩm thời gian thực.

---

## 🛠 Công nghệ sử dụng
*   **Ngôn ngữ:** Python 3.x
*   **Xử lý phân tán:** Apache Spark (PySpark)
*   **Cơ sở dữ liệu:** MongoDB (NoSQL)
*   **Thuật toán:** ALS (Collaborative Filtering) - Spark MLlib
*   **Web Framework:** Flask
*   **Frontend:** Bootstrap 5, Chart.js

---

## 📂 Cấu trúc dự án
```text
Amazon_Recommender_System/
├── data/                    # Chứa dữ liệu (Được gitignore)
│   ├── raw/                 # Dữ liệu JSON gốc từ Amazon
│   ├── processed/           # Dữ liệu Parquet sau khi ETL
│   └── checkpoints/         # Lưu trữ Model đã huấn luyện
├── notebooks/               # Jupyter Notebook phân tích dữ liệu khoa học
├── src/                     # Mã nguồn chính
│   ├── templates/           # Giao diện HTML (Dashboard, Product Detail)
│   ├── 1_ingestion.py       # Nạp dữ liệu thô vào MongoDB (Data Lake)
│   ├── 2_etl_processing.py  # Làm sạch, chuẩn hóa và lưu vào Data Warehouse
│   ├── 3_model_training.py  # Huấn luyện mô hình AI và lưu kết quả gợi ý
│   └── 4_app_server.py      # Chạy Web Server (Flask)
├── requirements.txt         # Các thư viện cần thiết
└── README.md                # Tài liệu dự án
```
---

## ⚙️ Hướng dẫn Cài đặt & Chạy

### 1\. Chuẩn bị môi trường

*   Cài đặt **Java (JDK 11)**.
*   Cài đặt **MongoDB** và chạy server tại localhost:27017.
*   Cài đặt các thư viện Python:

pip install -r requirements.txt

### 2\. Quy trình chạy (Pipeline)

Thực hiện lần lượt các bước sau để xây dựng hệ thống:

*   **Bước 1: Nạp dữ liệu (Ingestion)**

python src/1\_ingestion.py

*   **Bước 2: Xử lý ETL (Cleaning)**

python src/2\_etl\_processing.py

*   **Bước 3: Huấn luyện AI (Training)**

python src/3\_model\_training.py

*   **Bước 4: Khởi chạy Web App**

python src/4\_app\_server.py

### 3\. Truy cập

Mở trình duyệt và truy cập: **http://127.0.0.1:5000**

## 📊 Nguồn dữ liệu

Dự án sử dụng bộ dữ liệu **Amazon Review Data (2018)** - Danh mục _Sports and Outdoors_.

*   **Nguồn:** [UCSD Datasets (Jianmo Ni)](https://www.google.com/url?sa=E&q=https%3A%2F%2Fnijianmo.github.io%2Famazon%2Findex.html)
*   **Quy mô:** ~3 triệu đánh giá, ~1 triệu sản phẩm.
*   _Lưu ý: Dữ liệu thô không được upload kèm repository này do kích thước lớn._

## 👤 Tác giả

**Nguyễn Lâm Trình**

*   Đồ án môn học: Mô hình hóa và Quản lý hệ thống dữ liệu lớn.