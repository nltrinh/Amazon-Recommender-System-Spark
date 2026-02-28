from flask import Flask, render_template, request, jsonify
from pymongo import MongoClient
import json
from datetime import datetime

app = Flask(__name__)

# --- KẾT NỐI MONGODB ---
client = MongoClient("mongodb://localhost:27017/")
db = client["amazon_bigdata_v2"]

# --- HÀM HỖ TRỢ: LẤY DATA THẬT ---
def get_user_profile(user_id):
    """
    Lấy thông tin User (Tên thật đã có sẵn trong bảng users nhờ bước ETL mới)
    Và lấy lịch sử mua hàng từ raw_reviews
    """
    # 1. Tìm thông tin trong bảng users (Đã có tên thật)
    user_meta = db["users"].find_one({"reviewerID": user_id})
    
    if user_meta:
        # Lấy tên từ DB, nếu null thì dùng ID
        name = user_meta.get('name', user_id)
        review_count = user_meta.get('review_count', 0)
    else:
        name = user_id
        review_count = 0

    # 2. Lấy lịch sử mua hàng (5 sản phẩm gần nhất)
    # Vẫn query bảng raw để lấy danh sách ASIN đã mua
    history_cursor = db["raw_reviews"].find({"reviewerID": user_id}).sort("unixReviewTime", -1).limit(10)
    
    history_items = []
    seen_asins = set() # Lọc trùng sản phẩm
    
    for h in history_cursor:
        asin = h['asin']
        if asin in seen_asins: continue
        
        # Lấy chi tiết sản phẩm
        p = db["products"].find_one({"asin": asin})
        if p:
            seen_asins.add(asin)
            history_items.append({
                "title": p.get('title', 'No Title'),
                "image": p.get('image', ''),
                "price": round(p.get('price', 0), 2) if isinstance(p.get('price'), float) else 0,
                "rating": h.get('overall', 0)
            })
        
        if len(history_items) >= 5: break

    return {
        "id": user_id,
        "name": name,          # Tên thật
        "review_count": review_count,
        "history": history_items,
        "purchased_asins": list(seen_asins)
    }

def get_system_stats():
    """Lấy thống kê hệ thống cho biểu đồ & Dropdown"""
    top_brands = list(db["stats_top_brands"].find())
    rating_stats = list(db["stats_rating_dist"].find())
    
    # Lấy top 50 user để hiển thị dropdown (Lấy cả ID và Tên)
    users_list = list(db["users"].find({}, {"reviewerID": 1, "name": 1}).sort("review_count", -1).limit(50))
    
    return {
        "users_list": users_list,
        "brand_labels": json.dumps([x['brand'] for x in top_brands]),
        "brand_data": json.dumps([x['count'] for x in top_brands]),
        "rating_labels": json.dumps([f"{x['overall']} Sao" for x in rating_stats]),
        "rating_data": json.dumps([x['count'] for x in rating_stats])
    }

# --- ROUTE 1: DASHBOARD ---
@app.route('/', methods=['GET', 'POST'])
def index():
    stats = get_system_stats()
    
    # 1. Xử lý chọn User
    input_user = request.args.get('user_input', '').strip()
    dropdown_user = request.args.get('user_id', '')
    
    if input_user: selected_user_id = input_user
    elif dropdown_user: selected_user_id = dropdown_user
    elif stats['users_list']: selected_user_id = stats['users_list'][0]['reviewerID']
    else: selected_user_id = "Guest"

    limit = int(request.args.get('limit', 12))

    # 2. Lấy Profile thật
    user_profile = get_user_profile(selected_user_id)
    purchased_set = set(user_profile.get('purchased_asins', []))

    # 3. Lấy Gợi ý từ AI
    recommendations = []
    rec_status = "AI_MATCH" # Trạng thái
    
    user_rec_doc = db["recommendations"].find_one({"reviewerID": selected_user_id})
    
    if user_rec_doc:
        raw_recs = user_rec_doc.get('recommendations', [])
        
        # 1. LỌC BỎ SẢN PHẨM ĐÃ MUA (Logic cũ)
        filtered_recs = [r for r in raw_recs if r['asin'] not in purchased_set]
        
        # 2. Lấy danh sách ASIN để query (Lấy dư ra 50 cái để trừ hao lọc trùng)
        all_asin_list = [item['asin'] for item in filtered_recs]
        score_map = {item['asin']: item['score'] for item in filtered_recs}
        
        # 3. Query thông tin sản phẩm từ MongoDB
        # (Lưu ý: Bước này có thể trả về các dòng có ASIN giống nhau nếu DB bị dư dữ liệu)
        products_raw = list(db["products"].find({"asin": {"$in": all_asin_list}}))
        
        # 4. Gán điểm và Sắp xếp trước
        products_processed = []
        for p in products_raw:
            # Gán score từ model vào sản phẩm
            p['score'] = round(score_map.get(p['asin'], 0), 2)
            # Làm tròn giá tiền
            if isinstance(p.get('price'), float): 
                p['price'] = round(p['price'], 2)
            products_processed.append(p)
            
        # Sắp xếp giảm dần theo điểm (Quan trọng: Để giữ lại bản ghi có điểm cao nhất/đầu tiên khi lọc)
        products_sorted = sorted(products_processed, key=lambda x: x['score'], reverse=True)
        
        # 5. --- [QUAN TRỌNG] LỌC TRÙNG MÃ ASIN ---
        recommendations = []
        seen_asins = set() # Tập hợp chứa các mã đã lấy
        
        for p in products_sorted:
            current_asin = p['asin']
            
            # Nếu mã này chưa có trong danh sách đã lấy -> Thêm vào
            if current_asin not in seen_asins:
                recommendations.append(p)
                seen_asins.add(current_asin)
            
            # Nếu đã lấy đủ số lượng User yêu cầu (limit) thì dừng ngay
            if len(recommendations) >= limit:
                break
                
    else:
        # User mới: Lấy Trending
        rec_status = "TRENDING"
        # Cũng áp dụng lọc trùng cho Trending để chắc chắn
        raw_trending = list(db["products"].find().limit(limit * 2)) # Lấy dư
        
        recommendations = []
        seen_asins = set()
        
        for p in raw_trending:
            if p['asin'] not in seen_asins:
                p['score'] = "Hot"
                if isinstance(p.get('price'), float): p['price'] = round(p['price'], 2)
                recommendations.append(p)
                seen_asins.add(p['asin'])
            if len(recommendations) >= limit: break

    return render_template('dashboard.html', 
                           **stats,
                           user=user_profile,
                           recommendations=recommendations,
                           limit=limit,
                           rec_status=rec_status,
                           page_type="home")

# --- ROUTE 2: TÌM KIẾM ---
@app.route('/search')
def search():
    query = request.args.get('q', '')
    stats = get_system_stats()
    results = []
    if query:
        results = list(db["products"].find({"title": {"$regex": query, "$options": "i"}}).limit(20))
        for p in results:
             if isinstance(p.get('price'), float): p['price'] = round(p['price'], 2)
    
    dummy_user = {"id": "Guest", "name": "Khách tìm kiếm", "review_count": 0, "history": []}
    
    return render_template('dashboard.html', 
                           **stats,
                           user=dummy_user,
                           search_query=query, 
                           recommendations=results, 
                           page_type="search")

# --- ROUTE 3: CHI TIẾT ---
@app.route('/product/<asin>')
def product_detail(asin):
    product = db["products"].find_one({"asin": asin})
    if product and isinstance(product.get('price'), float): product['price'] = round(product['price'], 2)
    
    similar = []
    if product:
        # Gợi ý sản phẩm cùng Brand
        similar = list(db["products"].find({"brand": product.get('brand'), "asin": {"$ne": asin}}).limit(4))
        for p in similar:
             if isinstance(p.get('price'), float): p['price'] = round(p['price'], 2)
    
    return render_template('product_detail.html', product=product, similar_products=similar)

# --- ROUTE 4: SUBMIT RATING ---
@app.route('/submit_rating', methods=['POST'])
def submit_rating():
    data = request.json
    db["raw_reviews"].insert_one({
        "reviewerID": data.get('user_id'),
        "asin": data.get('asin'),
        "overall": float(data.get('rating')),
        "unixReviewTime": datetime.now().timestamp(),
        "reviewerName": "Web User" # Ghi chú tên cho dữ liệu mới
    })
    return jsonify({"status": "success", "message": "Đã lưu đánh giá!"})

if __name__ == '__main__':
    app.run(debug=True, port=5000)