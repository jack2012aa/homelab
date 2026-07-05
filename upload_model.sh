# 關閉 AWS CLI 的分塊傳輸與憑證檢查
export AWS_ACCESS_KEY_ID=user
export AWS_SECRET_ACCESS_KEY=password

# 建立名為 models 的 Bucket (mb = make bucket)
aws --endpoint-url http://localhost:8333 s3 mb s3://models

# 複製本機的模型到 SeaweedFS (cp = copy)
aws --endpoint-url http://localhost:8333 s3 cp ./data-compression/best_vqvae.onnx s3://models/best_vqvae.onnx
aws --endpoint-url http://localhost:8333 s3 cp ./data-compression/best_vqvae.onnx.data s3://models/best_vqvae.onnx.data
