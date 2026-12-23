# Chạy pipeline từ máy mới

Hướng dẫn dùng PowerShell 7.3+ trên Windows, Docker Desktop ở chế độ Linux containers, Git, Python 3.11, PostgreSQL có psql, k3d, kubectl và Helm. Dành khoảng 12 GB RAM cho Docker và kiểm tra dung lượng trống trước khi tải dữ liệu lịch sử. Spark chạy trong Kubernetes. Cần Internet để tải image, thư viện, danh mục ngành và dữ liệu DNSE.

## 1. Lấy mã nguồn

```powershell
git clone --depth 1 https://github.com/amannotaboy/Stock-Market-data-pipeline.git
Set-Location Stock-Market-data-pipeline
Copy-Item .env.example .env
New-Item -ItemType Directory -Force .local,data/dashboard,logs | Out-Null
py -3.11 -m venv .venv
$python = '.\.venv\Scripts\python.exe'
& $python -m pip install pyarrow==17.0.0
```

Chạy các lệnh tiếp theo ở thư mục gốc repo trong cùng cửa sổ PowerShell. Chỉ sao chép mẫu khi chưa có `.env`.

## 2. Tạo database và cấu hình riêng

Với PostgreSQL chạy trên máy Windows ở cổng 5432, tạo hai database nếu chưa có.

```powershell
psql -h localhost -U postgres -d postgres -c "CREATE DATABASE airflow;"
psql -h localhost -U postgres -d postgres -c "CREATE DATABASE stock_pipeline;"
& $python -c "import base64,os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
```

Điền `.env` và giữ file trên máy cá nhân.

| Biến | Giá trị |
|---|---|
| `AIRFLOW_FERNET_KEY` | Kết quả lệnh Python ở trên. Giữ nguyên khóa sau khi khởi tạo. |
| `AIRFLOW_DATABASE_URL`, `STOCK_STATE_DATABASE_URL` | Thay tài khoản và mật khẩu trong URL mẫu. Mã hóa ký tự đặc biệt theo URL. Tài khoản cần quyền tạo bảng trong database tương ứng. Container truy cập máy Windows qua `host.docker.internal`. |
| `DNSE_API_KEY`, `DNSE_API_SECRET` | Cặp khóa do DNSE cấp cho tài khoản có quyền đọc dữ liệu. |
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` | Tạo thông tin quản trị riêng cho volume mới, dùng mật khẩu dài và ngẫu nhiên. |
| `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY` | Dùng tài khoản có quyền đọc ghi các bucket ở bước 4. Với bản thử nghiệm cục bộ trên volume mới có thể dùng tạm cặp quản trị tương ứng. |

Không chuyển image MinIO trên volume đã có dữ liệu khi chưa kiểm tra tương thích. Nếu PostgreSQL từ chối kết nối, kiểm tra địa chỉ lắng nghe, firewall và quyền trong `pg_hba.conf` cho mạng Docker.

## 3. Khởi tạo Spark trên k3d

Dùng mạng riêng chưa bị chiếm. Nếu đổi subnet, cập nhật cùng địa chỉ MinIO trong `docker-compose.yaml` và `k8s/minio-service.yaml`. Địa chỉ mặc định là `172.21.0.7`.

```powershell
k3d cluster create stock-k3d --agents 2 --api-port 6550 --subnet 172.21.0.0/16 --k3s-arg '--tls-san=k3d-stock-k3d-serverlb@server:0'
kubectl config use-context k3d-stock-k3d
kubectl wait --for=condition=Ready nodes --all --timeout=180s
helm repo add spark https://apache.github.io/spark-kubernetes-operator
helm repo update
helm upgrade --install spark spark/spark-kubernetes-operator --namespace default --wait
kubectl get crd sparkapplications.spark.apache.org
if (!(kubectl -n default get sa spark --ignore-not-found -o name)) { kubectl -n default create sa spark }
kubectl apply -f k8s/spark-rbac.yaml
kubectl apply -f k8s/airflow-spark-rbac.yaml
kubectl apply -f k8s/minio-service.yaml
```

Dùng [Apache Spark Kubernetes Operator](https://github.com/apache/spark-kubernetes-operator). Chỉ tiếp tục khi CRD ở trên đã tồn tại. Airflow tự gửi ứng dụng từ mẫu `k8s/spark-ohlcv.yaml`.

Tạo kubeconfig riêng cho Airflow. Nếu Secret chưa có token, đợi vài giây rồi chạy lại khối lệnh.

```powershell
$auth = kubectl -n default get secret airflow-spark-submitter-token -o json | ConvertFrom-Json
if (!$auth.data.token) { throw 'Chưa có token Airflow' }
$token = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($auth.data.token))
$cfg = @{
  apiVersion='v1'; kind='Config'; 'current-context'='stock'
  clusters=@(@{name='stock'; cluster=@{server='https://k3d-stock-k3d-serverlb:6443'; 'certificate-authority-data'=$auth.data.'ca.crt'}})
  users=@(@{name='airflow'; user=@{token=$token}})
  contexts=@(@{name='stock'; context=@{cluster='stock'; user='airflow'; namespace='default'}})
}
$cfg | ConvertTo-Json -Depth 10 | Set-Content -Encoding utf8NoBOM .local/airflow-kubeconfig
```

## 4. Kết nối MinIO

Chuyển khóa MinIO từ cấu hình Compose sang Kubernetes trong cụm vừa tạo. Không chia sẻ nội dung `.local` hoặc kết quả `docker compose config` có chứa mật khẩu.

```powershell
docker compose config --quiet
if ($LASTEXITCODE) { throw 'Kiểm tra .env' }
$envMap = (docker compose config --format json | ConvertFrom-Json).services.airflow.environment
@{
  apiVersion='v1'; kind='Secret'
  metadata=@{name='minio-spark-credentials'; namespace='default'}
  stringData=@{'access-key'=$envMap.MINIO_ACCESS_KEY; 'secret-key'=$envMap.MINIO_SECRET_KEY}
} | ConvertTo-Json -Depth 5 | kubectl apply --server-side -f -
docker compose up -d minio
```

Mở [MinIO](http://localhost:9101), đăng nhập bằng tài khoản quản trị và tạo các bucket `stock-raw`, `stock-lakehouse`, `stock-dashboard`. Giữ quyền truy cập riêng tư.

## 5. Build và chạy lần đầu

```powershell
& $python scripts/refresh.py --build
docker compose ps
docker compose exec -T airflow airflow dags list-import-errors
docker compose exec -T airflow cat /opt/airflow/standalone_admin_password.txt
```

Lệnh cuối hiện mật khẩu cục bộ của `admin`. Mở [Airflow](http://localhost:8080), kiểm tra DAG đã được nạp và bật `dnse_market_universe_daily`. Việc bật lịch có thể tự tạo lượt chạy gần nhất. Đợi lượt đó hoàn tất trước khi nạp thêm. Dashboard chưa có dữ liệu cho tới lần xuất thành công đầu tiên.

Để nạp một khoảng lịch sử, chọn **Trigger DAG** và nhập cấu hình dưới đây. Thay hai ngày ví dụ bằng các phiên đã kết thúc mà tài khoản DNSE truy cập được. Bắt đầu với khoảng ngắn vì mỗi phiên có thể cần truy vấn toàn thị trường.

```json
{"from_date":"2026-11-30","to_date":"2026-12-01","resolution":"1","backfill":true}
```

Theo dõi các task đến khi xuất dữ liệu thành công. Kiểm tra Spark và bản xuất hiện hành.

```powershell
kubectl -n default get sparkapplications.spark.apache.org,pods
& $python scripts/status.py
& $python scripts/check_snapshot.py
```

Mở [Market Atlas](http://localhost:8501), đối chiếu ngày và mã snapshot ở mục **Độ phủ dữ liệu** với bản xuất trên máy. Nếu chưa có `data/dashboard/CURRENT`, kiểm tra task lỗi đầu tiên trong Airflow trước khi chạy bù.

## 6. Những lần sau

```powershell
& $python scripts/refresh.py
```

Lệnh trên chỉ liệt kê khoảng thiếu từ snapshot cục bộ. Để khởi động lại dịch vụ và chạy bù, thêm `--run` để chạy bù. Chỉ dùng `--build` khi cần cập nhật image. Xem [README](README.md) để kiểm tra dữ liệu và xử lý lỗi. Khi các task đã kết thúc, có thể dừng bằng `docker compose stop` rồi `k3d cluster stop stock-k3d`. Giữ volume và database để dùng lại.
