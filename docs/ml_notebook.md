# ML Training Notebook — Feast offline store → XGBoost

Notebook này train một classifier phát hiện gian lận trong đó **feature đến qua Feast offline
store** (đúng point-in-time), join với một **bảng label** gian lận tổng hợp. Đây là bản thủ công,
dễ đọc, tương ứng với Kubeflow pipeline được mô tả trong
[`ml_training_pipeline.md`](ml_training_pipeline.md) — cùng các bước, nhưng chạy tương tác để dễ
khảo sát.

## Sản phẩm tạo ra

| Artifact | Đường dẫn |
|----------|-----------|
| Notebook | `ml/notebooks/fraud_training.ipynb` |
| Label generator | `ml/label_generator.py` → bảng `gold.customer_fraud_labels` |
| Model đã train | `ml/models/fraud_xgb.joblib` |

## Bảng label

Các giao dịch được sinh không mang cờ gian lận ground-truth, nên `ml/label_generator.py` tạo một
**bảng label** để notebook join vào — `gold.customer_fraud_labels` gồm `customer_id`, `label`
(0 = hợp lệ, 1 = gian lận), `event_timestamp` (key point-in-time cho Feast join) và `created`.

Label **config-driven và seeded** (`LabelConfig`): xác suất gian lận là một *hàm logistic có nhiễu*
của hành vi 90 ngày của khách, nên feature offline mang tín hiệu thật — nhưng không hoàn hảo:

```
logit = b0 + w_orders·z(total_orders_90d) + w_amount·z(total_amount_90d) + noise
p     = sigmoid(logit);   label ~ Bernoulli(p)
```

`b0` được hiệu chỉnh bằng bisection để tỉ lệ gian lận thực đạt `base_rate` (mặc định 8%). Đây là
ground truth **tổng hợp có chủ đích** và được ghi rõ như vậy — không phải một fraud oracle thật.
Đổi config hoặc seed sẽ định hình lại label.

```bash
set -a; . ./.env; set +a          # POSTGRES_USER / POSTGRES_PASSWORD (không secret trong code)
cd ml && uv run python label_generator.py
# -> wrote 117075 rows to gold.customer_fraud_labels — fraud=9327 (7.97%)
```

## Các bước của notebook

`ml/notebooks/fraud_training.ipynb`, theo thứ tự:

1. **Environment** — nạp thiết lập DB/Feast từ `.env` của repo (không hard-code secret); trỏ Feast
   tới `localhost:5432` (Postgres) / Redis.
2. **Entity dataframe** — đọc `gold.customer_fraud_labels` → `(customer_id, event_timestamp,
   label)`; lấy một **stratified sample** (30 000, giữ tỉ lệ gian lận) vì point-in-time join của
   Feast trên Postgres offline store là ~O(n²) — tăng `SAMPLE_N` để đánh đổi runtime lấy kích thước
   dữ liệu.
3. **Lấy feature qua Feast** — `store.get_historical_features(...)` kéo
   `customer_total_orders_90d:{total_orders_90d,total_amount_90d}` **as-of** `event_timestamp` của
   mỗi dòng (đúng point-in-time — không rò rỉ). Đây là điểm cốt lõi: feature đến *qua Feast*, không
   phải một SQL join viết tay.
4. **Train / validation split** — stratified 80/20.
5. **Train** — `XGBClassifier` (gradient-boosted trees; phù hợp dữ liệu tabular, gian lận mất cân
   bằng); `scale_pos_weight = neg/pos` xử lý mất cân bằng ~8%.
6. **Evaluate** — ROC-AUC, PR-AUC, precision/recall, confusion matrix, ROC curve + biểu đồ
   feature-importance.
7. **Save** — `joblib.dump` của `{model, features, metrics, trained_at, n_train}` →
   `ml/models/fraud_xgb.joblib` (artifact mà Kubeflow pipeline + inference API tiêu thụ).

## Chạy notebook

```bash
cd ml
kubectl port-forward -n data-platform svc/postgres 5432:5432 &   # nếu chưa truy cập được
set -a; . ../.env; set +a

# Tương tác:
uv run jupyter lab notebooks/fraud_training.ipynb
# Hoặc headless (chạy lại toàn bộ cell tại chỗ):
uv run jupyter nbconvert --to notebook --execute --inplace \
  --ExecutePreprocessor.timeout=600 notebooks/fraud_training.ipynb
```

> Redis **không** cần ở đây — retrieval historical/offline chỉ chạm Postgres offline store. Chỉ
> registry (`feast` DB) + offline store (`gold`) được đọc.

## Kết quả tham chiếu (sample = 30 000)

| Metric | Giá trị |
|--------|---------|
| ROC-AUC (validation) | **0.877** |
| PR-AUC (validation) | 0.529 |
| Fraud recall | 0.80 |
| Fraud precision | 0.26 |

Confusion matrix `[[TN FP][FN TP]]` = `[[4435 1087][97 381]]`. Với `scale_pos_weight`, model ưu
tiên **recall** (bắt gian lận) hơn precision — đánh đổi thường thấy trong fraud; ngưỡng quyết định
có thể tinh chỉnh phía sau. AUC ≈ 0.88 (không phải ~1.0) xác nhận label tổng hợp mang tín hiệu thực
tế, học được chứ không tách trivial.

## Contract của model artifact

`ml/models/fraud_xgb.joblib` là một dict:

```python
{
  "model":        XGBClassifier,          # đã fit
  "features":     ["total_orders_90d", "total_amount_90d"],  # đúng thứ tự input
  "feature_view": "customer_total_orders_90d",
  "metrics":      {"roc_auc": ..., "pr_auc": ...},
  "trained_at":   "<UTC ISO-8601>",
  "n_train":      24000,
}
```

Inference API sẽ nạp dict này, đọc cùng hai feature từ Feast **online** store cho một `customer_id`,
và gọi `model.predict_proba`.

## Môi trường

uv project độc lập `ml/` (Python 3.12) — như `feature_store/`, vì `feast` ghim numpy≥2 / pyarrow≥21
xung đột với stack bị Flink chặn ở root. Dep chính: `feast[postgres,redis]`, `scikit-learn`,
`xgboost`, `joblib`, `jupyterlab`.

## Tiếp theo — Kubeflow

Kubeflow pipeline chuyển đúng các bước này thành các KFP component (load → split → train → evaluate
→ register) với **distributed XGBoost** ở bước train và đăng ký model MLflow — xem
[`ml_training_pipeline.md`](ml_training_pipeline.md).

---

[← Danh mục tài liệu](README.md)
