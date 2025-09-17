import pandas as pd
import numpy as np
import psycopg2
from flask import Flask, render_template, request
import json
import math
import joblib
from functools import lru_cache
import re

# Khởi tạo ứng dụng Flask
app = Flask(__name__)

# --- THÔNG TIN KẾT NỐI DATABASE ---
DB_HOST = "localhost"
DB_NAME = "tiki"
DB_USER = "tiki"
DB_PASS = "tiki"
DB_PORT = "1705"

# --- TẢI CÁC ARTIFACTS KHI KHỞI ĐỘNG ---
try:
    review_model = joblib.load('review_count_model.joblib')
    rating_model = joblib.load('rating_average_model.joblib')
    with open('model_performance.json', 'r') as f:
        model_performance = json.load(f)
    with open('all_brands.json', 'r', encoding='utf-8') as f:
        all_brands_list = json.load(f)
    print("✅ Tải mô hình, hiệu suất và danh sách thương hiệu thành công!")
except FileNotFoundError:
    print("❌ LỖI: Không tìm thấy tệp mô hình/hiệu suất. Vui lòng chạy 'model_training.py' trước.")
    review_model, rating_model, model_performance, all_brands_list = [None] * 4

def get_db_connection():
    try:
        return psycopg2.connect(host=DB_HOST, database=DB_NAME, user=DB_USER, password=DB_PASS, port=DB_PORT)
    except psycopg2.OperationalError as e:
        print(f"LỖI: Không thể kết nối đến PostgreSQL: {e}")
        return None

@lru_cache(maxsize=1)
def get_full_data():
    print("Đang tải dữ liệu từ database (lần đầu)...")
    conn = get_db_connection()
    if not conn: return None
    try:
        query = 'SELECT id, name, price, discount_rate, rating_average, review_count, thumbnail_url, brand_name FROM public."products";'
        df = pd.read_sql_query(query, conn)
        numeric_cols = ['price', 'discount_rate', 'rating_average', 'review_count']
        for col in numeric_cols:
            df[col] = pd.to_numeric(df[col], errors='coerce').fillna(0)
        df.dropna(subset=['brand_name'], inplace=True)
        df = df[df['brand_name'] != '']
        return df
    finally:
        if conn: conn.close()

@app.route('/')
def dashboard():
    # (Code dashboard giữ nguyên như phiên bản trước)
    df = get_full_data()
    if df is None:
        return render_template('error.html', message="Không thể kết nối hoặc tải dữ liệu từ database.")
    
    min_price_overall = math.floor(df['price'].min())
    max_price_overall = math.ceil(df['price'].max())

    selected_brands = request.args.getlist('brand')
    min_price = request.args.get('min_price', min_price_overall, type=float)
    max_price = request.args.get('max_price', max_price_overall, type=float)
    min_rating = request.args.get('min_rating', type=float)

    filtered_df = df.copy()
    if selected_brands:
        filtered_df = filtered_df[filtered_df['brand_name'].isin(selected_brands)]
    filtered_df = filtered_df[filtered_df['price'].between(min_price, max_price)]
    if min_rating is not None:
        filtered_df = filtered_df[filtered_df['rating_average'] >= min_rating]

    total_products = len(filtered_df)
    avg_price = filtered_df['price'].mean() if total_products > 0 else 0
    avg_rating = filtered_df['rating_average'].mean() if total_products > 0 else 0
    
    kpis = {'total_products': f"{total_products:,}", 'avg_price': f"{avg_price:,.0f} ₫", 'avg_rating': f"{avg_rating:.1f} ★"}
    brand_counts = filtered_df['brand_name'].value_counts().nlargest(10)
    chart_top_brands = {'labels': brand_counts.index.tolist(), 'data': brand_counts.values.tolist()}
    rating_bins = pd.cut(filtered_df['rating_average'], bins=[0, 1, 2, 3, 4, 5], right=False, labels=['0-1 ★', '1-2 ★', '2-3 ★', '3-4 ★', '4-5 ★'])
    rating_dist = rating_bins.value_counts().sort_index()
    chart_rating_dist = {'labels': rating_dist.index.tolist(), 'data': rating_dist.values.tolist()}
    discount_bins = pd.cut(filtered_df['discount_rate'], bins=[-1, 0, 10, 20, 30, 50, 101], labels=['0%', '1-10%', '11-20%', '21-30%', '31-50%', '>50%'])
    discount_dist = discount_bins.value_counts().sort_index()
    chart_discount_dist = {'labels': discount_dist.index.tolist(), 'data': discount_dist.values.tolist()}
    table_data = filtered_df.head(200).to_dict(orient='records')

    return render_template('dashboard.html', kpis=kpis, chart_top_brands=json.dumps(chart_top_brands),
                           chart_rating_dist=json.dumps(chart_rating_dist), chart_discount_dist=json.dumps(chart_discount_dist),
                           table_data=table_data, all_brands=all_brands_list,
                           price_range={'min': min_price_overall, 'max': max_price_overall},
                           selected_brands=selected_brands, selected_min_price=min_price,
                           selected_max_price=max_price, min_rating=request.args.get('min_rating', ''))

def preprocess_text_for_prediction(text):
    if not isinstance(text, str): return ""
    text = text.lower()
    text = re.sub(r'\([^)]*\)|\[[^\]]*\]', '', text)
    text = re.sub(r'[^a-z0-9\sàáạảãâầấậẩẫăằắặẳẵèéẹẻẽêềếệểễìíịỉĩòóọỏõôồốộổỗơờớợởỡùúụủũưừứựửữỳýỵỷỹđ]', '', text)
    return text.strip()

@app.route('/predict', methods=['GET', 'POST'])
def predict():
    if not all([review_model, rating_model, model_performance, all_brands_list]):
        return render_template('error.html', message="Mô hình chưa được huấn luyện hoặc tải lỗi. Vui lòng chạy kịch bản training.")

    prediction_results, form_data = None, None

    if request.method == 'POST':
        form_data = request.form.to_dict()
        input_df = pd.DataFrame([form_data])
        
        # Áp dụng các bước xử lý tương tự như lúc training
        input_df['name'] = input_df['name'].apply(preprocess_text_for_prediction)
        for col in ['price', 'original_price', 'discount', 'discount_rate']:
            input_df[col] = pd.to_numeric(input_df[col])

        # Dự đoán
        review_pred_log = review_model.predict(input_df)[0]
        rating_pred = rating_model.predict(input_df)[0]

        prediction_results = {
            'review_count': np.expm1(review_pred_log),
            'rating_average': max(0, min(5, rating_pred))
        }

    return render_template('prediction.html', all_brands=all_brands_list, 
                           prediction=prediction_results, form_data=form_data, 
                           performance=model_performance)

if __name__ == '__main__':
    app.run(debug=True, port=5001)
