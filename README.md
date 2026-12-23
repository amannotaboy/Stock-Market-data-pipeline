# Stock Market · DNSE và Market Atlas

Pipeline lấy nến phút cho cổ phiếu Việt Nam, VNINDEX và VN30. Airflow điều phối thu thập, Spark/Scala chuẩn hóa dữ liệu trên k3d và ghi Iceberg vào MinIO. Market Atlas đọc một bản xuất Parquet đã đối soát. Giá hiển thị là giá lịch sử chưa điều chỉnh sự kiện doanh nghiệp.

**Lần đầu chạy dự án?** Làm theo [SETUP.md](SETUP.md) để tạo hạ tầng và nạp phiên giao dịch đầu tiên.

## Chạy trên máy đã cấu hình

Mở PowerShell trong thư mục chứa `docker-compose.yaml`. Máy cần Docker Desktop, cụm k3d `stock-k3d`, PostgreSQL và môi trường Python có PyArrow. Giữ nguyên volume MinIO cùng các file cấu hình riêng của máy.

```powershell
$python = '.\.venv\Scripts\python.exe'
docker compose config --quiet
& $python scripts/refresh.py
```

Lệnh cuối chỉ in các khoảng có thể thiếu. Chọn **một** thao tác phù hợp.

| Thao tác | Lệnh PowerShell |
|---|---|
| Trạng thái snapshot và log các lượt chạy bù | `& $python scripts/status.py` |
| Mở riêng dashboard đã build | `docker compose up -d --no-build dashboard` |
| Khởi động dịch vụ và chạy bù, giữ container hiện có | `& $python scripts/refresh.py --run` |
| Build và triển khai sau khi sửa Scala, Dockerfile hoặc thư viện | `& $python scripts/refresh.py --build` |
| Triển khai và chạy bù đến ngày cụ thể | `& $python scripts/refresh.py --build --run --until 2026-12-22` |
| Kiểm tra toàn bộ dữ liệu web hiện hành | `& $python scripts/check_snapshot.py` |

Cờ `--build` build Spark trước, nạp image vào k3d, sau đó build Airflow và web. Chỉ triển khai lại khi không có task đang chạy vì Compose có thể tạo lại container Airflow. DAG, script và manifest được mount trực tiếp. Cờ `--run` dùng image sẵn có và mở lịch DAG. Nếu thu thập bị gián đoạn, chạy lại cùng lệnh để kiểm tra các run ID đã có.

- [Market Atlas](http://127.0.0.1:8501) có bốn trang Tổng quan, Chi tiết mã, So sánh và Độ phủ dữ liệu.
- [Airflow](http://localhost:8080) hiển thị từng task. Kiểm tra [heartbeat](http://localhost:8080/health) và log task cùng nhau.
- [MinIO Console](http://localhost:9101) quản lý bucket. Endpoint S3 trên máy là `http://localhost:9100`.

## Từ dữ liệu nguồn đến dashboard

```mermaid
flowchart TD
  A[DNSE] --> B[Collector Airflow]
  B --> C[MinIO stock-raw]
  B --> P[PostgreSQL crawl_runs]
  C --> D[Bronze OHLCV arrays]
  D --> E[Kiểm tra từng nến]
  E --> F[Silver nến phút]
  E --> R[Silver nến bị loại]
  F --> G[Gold nến ngày và chỉ báo]
  G --> H[Đối soát và xuất Parquet]
  F --> H
  C --> I[Danh mục mã]
  I --> H
  H --> J[Market Atlas]
  H --> K[MinIO stock-dashboard]
```

DAG `dnse_market_universe_daily` chạy lúc **17:30 giờ Việt Nam từ thứ Hai đến thứ Sáu**. `catchup=False`, tối đa một run hoạt động để tránh hai job thay cùng bảng. Ngày dữ liệu của run theo lịch lấy từ cuối khoảng lịch. Tên run có thể mang ngày trước phiên cần lấy. Các task lần lượt thu thập, submit SparkApplication, chờ thành công, export rồi publish.

### Quy tắc transform

Mã chính ở [OhlcvLakehouse.scala](spark/src/main/scala/vn/stockmarket/OhlcvLakehouse.scala). Catalog `stock_lake` sử dụng Iceberg v2 tại `s3a://stock-lakehouse/warehouse`. Mỗi lần chạy đọc lại lịch sử raw, kể cả nhánh backfill. Không xóa raw để tiết kiệm dung lượng khi còn dùng kiểu refresh này.

| Bảng | Mức chi tiết và quy tắc |
|---|---|
| `bronze.ohlcv_payload` | Một payload nguồn. Giữ đường dẫn, run ID, thời điểm lấy, mảng t/o/h/l/c/v ở gốc hoặc response. |
| `silver.ohlcv_rejected` | Nến không hợp lệ kèm lý do, vị trí và nguồn. Mảng rỗng đồng nhất không tạo nến. |
| `silver.ohlcv` | Khóa symbol, market_type, resolution, epoch_seconds. Chỉ giữ phút hợp lệ mới nhất theo fetched_at_utc, rồi đường dẫn và vị trí nếu trùng thời điểm. |
| `gold.ohlcv_daily` | Một dòng cho mỗi mã, loại thị trường, độ phân giải và ngày Việt Nam. Open/close theo epoch đầu/cuối, high/low theo cực trị, tổng volume và số nến. |

- Silver kiểm tra độ dài mảng, timestamp đúng phút, giá dương trong biên low/high, volume không âm. Volume bằng 0 hợp lệ. Không điền nến giả cho mã thanh khoản thấp. Chặn thay Silver nếu mất cả ngày của một loại thị trường đã có.
- MA20 dùng 20 giá đóng cửa quan sát gần nhất của từng mã. Thiếu 20 quan sát thì để trống. Giá tham chiếu là giá đóng cửa tại **phiên quan sát chung liền trước**. Mã vắng phiên đó không có mức thay đổi. `change_pct = 100 × (close − reference_close) / reference_close`.
- Giá cổ phiếu theo nghìn VND. Giá trị giao dịch ước tính là tổng từng phút của `close × volume × 1000`, không tính cho chỉ số. Đây là ước tính từ nến, không phải giá trị khớp lệnh chính xác.
- Các bảng commit riêng. Export đọc theo snapshot ID và so toàn bộ khóa, OHLC, khối lượng, số nến, thời điểm đầu/cuối, giá trị giao dịch và chỉ báo trước khi chuyển web sang bản mới.

## Web và phát hành

[Ứng dụng Streamlit](web/dashboard/app.py) dùng chung thư mục `data/dashboard` với Airflow, mount chỉ đọc trong container web. Khi chưa có `CURRENT`, web đọc trực tiếp thư mục gốc. Snapshot cũ có thể thiếu bảng độ phủ theo mã. Sau khi đối soát thành công, export đổi con trỏ `CURRENT` sang thư mục `release-*` hoàn chỉnh. Tải lại trang để xem bản mới. Không chép dữ liệu vào image.

| File | Vai trò |
|---|---|
| `metadata.json` | Mốc ngày, số dòng, nguồn, ID snapshot Gold và Silver |
| `ohlcv_daily.parquet` | Nến ngày và chỉ báo. Web vẫn tính chỉ báo cho bản bàn giao cũ. |
| `ohlcv_intraday.parquet` | Nến phút, lưu UTC và hiển thị Asia/Ho_Chi_Minh |
| `ohlcv_daily_metrics.parquet` | Thời điểm đầu/cuối và giá trị giao dịch ước tính |
| `dim_instrument.parquet` | Danh mục phân trang đầy đủ, sàn, ngành tham khảo và mã lịch sử |
| `symbol_daily_coverage.parquet` | Một bản ghi cho mỗi mã và ngày, kể cả ngày không có nến. Có ID snapshot Gold để kiểm tra chéo. |
| `trading_calendar.parquet` | Lịch theo sàn, số quan sát và các ngày cần kiểm tra |

Publish tạo ZIP và kiểm tra SHA-256 từng object trước khi cập nhật `stock-dashboard/latest.json`. Nếu publish lỗi, web local có thể đi trước MinIO. Chạy lại task publish sau khi sửa kết nối. Không dùng mốc thời gian file ZIP để suy ra ngày giao dịch cuối.

## Đọc khoảng trống trên biểu đồ

Trong thanh bên, **Ẩn ngày nghỉ và giờ nghỉ trưa** được bật mặc định. Biểu đồ chỉ thu gọn ngày mọi sàn đều nghỉ theo lịch và không có nến thật. Với nến phút, khoảng nghỉ kết thúc trước 13:00 giờ Việt Nam. Nếu có nến lúc 11:30 thì giữ nến và chỉ ẩn từ 11:31. Nếu phát hiện nến trong khoảng nghỉ, giữ nguyên trục. Tắt tùy chọn để xem thời gian liên tục.

Bước export dùng [symbol_coverage.py](scripts/symbol_coverage.py) tạo bảng Iceberg `stock_lake.gold.symbol_daily_coverage` và file Parquet đi kèm cho các mã từng xuất hiện trong Gold. Bảng dùng sàn theo danh mục snapshot hiện tại. Vào **Độ phủ dữ liệu → Độ phủ từng mã** để xem hoặc tải CSV.

| Trạng thái | Ý nghĩa |
|---|---|
| AVAILABLE | Có ít nhất một nến. Không bảo đảm đủ mọi phút. |
| WEEKEND, HOLIDAY | Ngày nghỉ theo lịch của dự án. |
| OUTSIDE_LISTING | Nằm ngoài thời gian niêm yết đã biết. |
| MISSING_DATA | Ngày dự kiến có giao dịch nhưng toàn thị trường không có nến. |
| MISSING_EXCHANGE | Thị trường có nến nhưng sàn của mã không có dữ liệu cổ phiếu. |
| NEEDS_REVIEW | Thiếu riêng mã. Kiểm tra giao dịch, nguồn, raw và nến bị loại trước khi kết luận. |

Không điền giá hay khối lượng giả. Một ngày có nến vẫn được giữ ngay cả khi lịch đánh dấu nghỉ. Không tự động chạy bù cho từng mã chỉ vì mã đó vắng nến.

## Chạy bù và theo dõi

Kế hoạch gom các ngày trong tuần liên tiếp chưa có dữ liệu, bỏ cuối tuần và các ngày nghỉ đã ghi nhận trong lịch. Trước 17:30 sẽ dừng ở hôm qua. Ngày ngoài phạm vi lịch chỉ là ứng viên, cần rà soát ngày nghỉ. Công cụ không tự phát hiện mọi trường hợp thiếu một vài mã trong phiên.

DAG phụ `dnse_repair_windows` quét lịch lúc 21:30 từ thứ Hai đến thứ Sáu. Tự động chỉ xét các khoảng trống đến ngày cuối snapshot đã công bố. Mọi khoảng đã có run ID chạy bù đều được loại trừ, kể cả khi lịch mới chỉ còn thiếu một phần khoảng cũ. Nếu một lượt thất bại, Clear task lỗi trong Airflow. Để chạy đến một mốc mới hơn, trigger thủ công với cấu hình `{"until":"2026-12-22"}` hoặc ghi ngày ISO vào `data/dashboard/repair-until.txt` trước khi trigger. DAG phụ và CLI dùng chung ID `manual__repair_<từ>_<đến>`. Thành công của DAG phụ chỉ xác nhận xếp hàng. Xem từng run của DAG chính và chạy lại kiểm tra độ phủ.

```powershell
docker compose ps
docker compose exec -T airflow airflow dags list-import-errors
docker compose exec -T airflow airflow dags list-runs -d dnse_market_universe_daily
kubectl --context k3d-stock-k3d get sparkapplications.spark.apache.org,pods -n default
docker compose logs --tail 60 dashboard
& $python scripts/check_snapshot.py --plan
```

Nếu run lỗi, đọc `logs/dag_id=.../run_id=.../task_id=...`, sửa nguyên nhân và Clear task lỗi cùng downstream trong Airflow. Collector bỏ qua mã đã ghi thành công trong cùng run và cửa sổ. Nếu SparkApplication đã thất bại, chạy lại từ task submit. Tránh xóa volume và tránh tạo lại container giữa lượt thu thập. Cấu hình LocalExecutor giới hạn hai worker, áp dụng khi triển khai lại. Container cũ dùng SequentialExecutor có thể mất heartbeat scheduler trong khi task dài vẫn ghi log.

## Kiểm tra sau khi chạy

Mở **Độ phủ dữ liệu** và đối chiếu ID snapshot trên web với `metadata.json` trong thư mục do `data/dashboard/CURRENT` trỏ đến. Chạy `scripts/check_snapshot.py` để dựng lại OHLCV ngày từ toàn bộ nến phút. Script thoát với mã lỗi nếu các khóa, số nến, giá, khối lượng, chỉ báo hoặc lịch không khớp.

Bản triển khai dùng Spark 3.5.7, Scala 2.12 và Iceberg 1.9.2. Cấu hình tài nguyên nằm trong [spark-ohlcv.yaml](k8s/spark-ohlcv.yaml). Mã web được mount trực tiếp vào container. Khi chỉ thay đổi giao diện, tải lại trang hoặc khởi động lại riêng dịch vụ dashboard.
