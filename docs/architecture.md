# Kiến trúc

Nền tảng chạy trên một cluster Kind và tách thành ba đường: **batch** tính feature lịch sử,
**streaming** tính feature theo cửa sổ, **online** phục vụ dự đoán. Feast là điểm nối giữa chúng.

![Kiến trúc tổng thể](images/Architecture.png)

## Luồng batch

1. Generator ghi giao dịch Parquet vào `s3a://raw-transactions/offline`.
2. **DP1** đưa dữ liệu thô vào Bronze (Delta) và kiểm định.
3. **DP2** chuẩn hóa sang Silver, rồi nạp star schema Gold vào PostgreSQL.
4. **DP3** tính `feat_customer_total_orders_90d`.
5. `materialize_offline_to_online` chép feature sang Redis mỗi giờ.

Xem [Spark Optimization](spark_optimization.md) và [Schema Design](schema_design.md).

## Luồng streaming

1. Producer gửi giao dịch vào topic `transactions_stream`, key theo `customer_id`.
2. Flink dedup theo `event_id`, gom tumbling window theo event-time, ghi vào `transaction_features`.
3. `feast-stream-online` ghi Redis; `feast-stream-offline` ghi `gold.feat_customer_txn_window`.

Kafka nằm giữa Flink và hai consumer để mỗi nơi nhận có thể lỗi, chậm hoặc đọc lại độc lập.
Xem [Flink Streaming](flink_streaming.md) và [Feature Store](feature_store.md).

## Training

Kubeflow join point-in-time feature với label, chia dữ liệu, train XGBoost bằng Dask, đăng ký
`fraud-xgboost` vào MLflow và version dữ liệu bằng Delta. Xem [Training Pipeline](ml_training_pipeline.md).

## Serving

1. Client gửi `customer_id` tới Feature Retrieval API qua NGINX.
2. API đọc feature từ Redis bằng Feast.
3. API gửi vector feature tới KServe `fraud-predictor`.
4. Predictor, đã nạp model từ MLflow, trả xác suất gian lận.

Nếu KServe không truy cập được, API vẫn trả feature với `inference_available=false`.

## Giám sát và retrain

DAG `data_drift_monitor` so phân phối feature với reference lúc train bằng PSI, đẩy kết quả lên
Pushgateway, rồi gọi Kubeflow tạo một run mới. Xem [Observability](observability.md).

## Giới hạn

- Model chỉ dùng hai feature batch; feature streaming chưa vào training và `/predict`.
- Event Kafka thô chưa được lưu vào lakehouse.
- DP1, DP2, DP3 cùng lịch hằng ngày nhưng chưa có phụ thuộc chéo giữa các DAG.
- Retrain chạy mỗi giờ, không phụ thuộc ngưỡng PSI, và có thể trúng cache Kubeflow.
- Model mới cần đổi version hoặc alias và restart predictor để được phục vụ.
- Trace chưa bao gồm lời gọi KServe và Redis; chưa có alert.

---

[← Danh mục tài liệu](README.md)
