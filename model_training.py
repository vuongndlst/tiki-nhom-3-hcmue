import pandas as pd
import numpy as np
import psycopg2
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import StandardScaler, OneHotEncoder
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.compose import ColumnTransformer
from sklearn.pipeline import Pipeline
from sklearn.impute import SimpleImputer
from xgboost import XGBRegressor
from sklearn.metrics import mean_absolute_error
import joblib
import json
import re

# --- THÔNG TIN KẾT NỐI DATABASE ---
DB_HOST = "localhost"
DB_NAME = "tiki"
DB_USER = "tiki"
DB_PASS = "tiki"
DB_PORT = "1705"

def get_data_from_db():
    print("Đang kết nối đến cơ sở dữ liệu...")
    try:
        conn = psycopg2.connect(
            host=DB_HOST, database=DB_NAME, user=DB_USER, password=DB_PASS, port=DB_PORT
        )
        # THÊM CỘT 'name' VÀO TRUY VẤN
        query = """
        SELECT name, price, original_price, discount, discount_rate, brand_name, review_count, rating_average 
        FROM public."products";
        """
        df = pd.read_sql_query(query, conn)
        conn.close()
        print(f"✅ Tải dữ liệu thành công! Tìm thấy {len(df)} dòng.")
        return df
    except Exception as e:
        print(f"❌ Lỗi khi kết nối hoặc tải dữ liệu: {e}")
        return None

def preprocess_text(text):
    """Làm sạch văn bản tên sản phẩm."""
    if not isinstance(text, str):
        return ""
    text = text.lower()
    text = re.sub(r'\(.*\)|\[.*\]', '', text) # Xóa text trong ngoặc
    text = re.sub(r'[^a-z0-9\sàáạảãâầấậẩẫăằắặẳẵèéẹẻẽêềếệểễìíịỉĩòóọỏõôồốộổỗơờớợởỡùúụủũưừứựửữỳýỵỷỹđ]', '', text)
    return text.strip()

def build_preprocessor():
    """Xây dựng pipeline tiền xử lý toàn diện."""
    numeric_features = ['price', 'original_price', 'discount', 'discount_rate']
    categorical_features = ['brand_name']
    text_feature = 'name'

    numeric_transformer = Pipeline(steps=[
        ('imputer', SimpleImputer(strategy='median')),
        ('scaler', StandardScaler())
    ])
    categorical_transformer = Pipeline(steps=[
        ('imputer', SimpleImputer(strategy='constant', fill_value='missing')),
        ('onehot', OneHotEncoder(handle_unknown='ignore', min_frequency=10)) # Bỏ qua các thương hiệu xuất hiện dưới 10 lần
    ])
    # Pipeline xử lý văn bản
    text_transformer = TfidfVectorizer(max_features=500, ngram_range=(1, 2))

    preprocessor = ColumnTransformer(
        transformers=[
            ('num', numeric_transformer, numeric_features),
            ('cat', categorical_transformer, categorical_features),
            ('text', text_transformer, text_feature)
        ],
        remainder='drop'
    )
    return preprocessor

def main():
    df = get_data_from_db()
    if df is None: return

    # Làm sạch cột tên sản phẩm
    df['name'] = df['name'].apply(preprocess_text)
    df.dropna(subset=['brand_name', 'name'], inplace=True)
    df = df[df['brand_name'] != '']
    
    all_brands = sorted(df['brand_name'].unique().tolist())
    with open('all_brands.json', 'w', encoding='utf-8') as f:
        json.dump(all_brands, f, ensure_ascii=False, indent=4)
    print("💾 Đã lưu danh sách thương hiệu vào 'all_brands.json'")

    features = ['name', 'price', 'original_price', 'discount', 'discount_rate', 'brand_name']
    targets = {
        'review_count': {'log_transform': True},
        'rating_average': {'log_transform': False}
    }
    
    preprocessor = build_preprocessor()
    model_performance = {}

    for target, config in targets.items():
        print("\n" + "="*50)
        print(f"🎯 HUẤN LUYỆN CHO MỤC TIÊU: '{target.upper()}'")
        print("="*50)

        df_target = df.dropna(subset=[target]).copy()
        X = df_target[features]
        y = df_target[target]

        if config['log_transform']:
            y = np.log1p(y)

        X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)
        
        model = XGBRegressor(n_estimators=300, learning_rate=0.05, max_depth=7, random_state=42, n_jobs=-1, early_stopping_rounds=15)
        
        pipeline = Pipeline(steps=[('preprocessor', preprocessor),
                                   ('regressor', model)])
        
        print(f"   --- Đang huấn luyện XGBoost (với NLP) cho '{target}'... ---")
        
        # Transform X_test để dùng cho early stopping
        X_test_transformed = pipeline.named_steps['preprocessor'].fit(X_train).transform(X_test)
        pipeline.fit(X_train, y_train, 
                     regressor__eval_set=[(X_test_transformed, y_test)], 
                     regressor__verbose=False)
        
        print("   ✅ Huấn luyện hoàn thành!")
        
        y_pred = pipeline.predict(X_test)
        
        if config['log_transform']:
            mae = mean_absolute_error(np.expm1(y_test), np.expm1(y_pred))
        else:
            mae = mean_absolute_error(y_test, y_pred)
        
        model_performance[target] = {'mae': mae}
        print(f"   📊 MAE trên tập kiểm tra: {mae:.2f}")

        model_filename = f"{target}_model.joblib"
        joblib.dump(pipeline, model_filename)
        print(f"   💾 Mô hình đã được lưu vào file: '{model_filename}'")

    with open('model_performance.json', 'w') as f:
        json.dump(model_performance, f, indent=4)
    print("\n💾 Đã lưu hiệu suất mô hình vào 'model_performance.json'")

if __name__ == "__main__":
    main()
