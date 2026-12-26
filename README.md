# Rate limiter phân tán cho API nhiều instance

Đây là phiên bản công khai, độc lập của Project 3. Đề tài nghiên cứu cách giới hạn lưu lượng đến nhiều API instance để giảm quá tải backend khi có traffic tăng đột biến hoặc lạm dụng, đồng thời giữ khả năng phục vụ client hợp lệ. Flash sale chỉ là bối cảnh giả định; prototype không phải API gateway hay hệ thống production.

## Đọc nhanh

- [Kết quả, ý nghĩa và giới hạn](docs/KET_QUA.md)
- [Bảng kết quả đầy đủ cho 46 cấu hình](docs/BANG_KET_QUA.md)
- [Cách chạy prototype và kiểm tra](docs/TAI_LAP.md)

## Bài toán và giải pháp

Rate limiter so sánh Fixed Window (quota theo cửa sổ thời gian) với Token Bucket (bucket token được nạp lại theo tốc độ cấu hình), và state riêng từng API với state dùng chung qua Redis. Redis Lua script cập nhật quota atomic để các API instance cùng ra quyết định trên một trạng thái chung. Nginx phân phối request qua các API; backend mô phỏng có capacity giới hạn.

```mermaid
flowchart LR
    C[Client hợp lệ và traffic bất thường] --> N[Nginx phân phối request]
    N --> A1[API instance 1 + rate limiter]
    N --> A2[API instance 2 + rate limiter]
    A1 <--> R[(Redis shared state)]
    A2 <--> R
    A1 --> B[Backend mô phỏng có capacity giới hạn]
    A2 --> B
```

## Kết quả chính bằng ngôn ngữ đơn giản

Trong một workload mixed đã định trước, khi không có limiter, backend mô phỏng bị quá tải median 1 575 request và phục vụ client hợp lệ khoảng 7.822 request/s. Với Redis Token Bucket, backend quá tải median 12 request còn legitimate goodput khoảng 19.924 request/s. Điều này cho thấy limiter giúp trong workload cụ thể này; không dự đoán kết quả cho backend production hoặc mọi traffic pattern.

Ở 250 request/s, backend mô phỏng không xử lý kịp và goodput giữ quanh 191 request/s dù tăng số API instance. Đây là giới hạn của backend trong cấu hình đo, không phải bằng chứng rằng API tự scale. Khi Redis bị pause, fail-open tiếp tục cho request đi qua còn fail-closed từ chối request không kiểm tra được quota; đây là demo outage có giới hạn, không phải bảo đảm HA production.

Trace HTTP chưa đủ để xác nhận Fixed Window tuân thủ quota trên toàn bộ cửa sổ; kết luận correctness vẫn là chưa đủ bằng chứng. Ba lần lặp cho mỗi cấu hình chỉ tạo thống kê mô tả, không có kiểm định ý nghĩa thống kê. Bảng có metric và caveat đầy đủ tại [kết quả](docs/KET_QUA.md) và [bảng 46 cấu hình](docs/BANG_KET_QUA.md).

![Số yêu cầu bị backend từ chối khi tải hỗn hợp](docs/images/mixed.png)

Hai đường cùng xuất phát từ mốc không giới hạn. Với Redis, số yêu cầu bị từ chối do quá tải giảm còn 300 khi dùng FW và 12 khi dùng TB. Mỗi điểm là trung vị ba lượt, thanh sai số biểu diễn khoảng nhỏ nhất đến lớn nhất.

## Đọc mã theo đường đi của một yêu cầu

1. [Nginx](deploy/nginx.conf) chia yêu cầu giữa hai API. Trong [hàm api](internal/server/server.go), API lấy mã khách và gọi `Allow` trước khi chuyển tiếp.
2. [Bộ giới hạn cục bộ](internal/limiter/local.go) giữ trạng thái riêng cho từng API. [Bộ giới hạn Redis](internal/limiter/redis.go) dùng [Fixed Window](internal/limiter/fixed_window.lua) hoặc [Token Bucket](internal/limiter/token_bucket.lua) để kiểm tra và cập nhật hạn mức trong một thao tác atomic.
3. [Hàm backend](internal/server/server.go) mô phỏng số chỗ xử lý hữu hạn. Yêu cầu bị chặn do hết hạn mức tại API và yêu cầu bị từ chối do backend quá tải được đếm riêng.
4. [Bộ tạo tải](cmd/loadgen/) tạo yêu cầu. [Bộ phân tích](scripts/analyze.py) kiểm tra quyết định theo từng khách, từng API nếu dùng trạng thái cục bộ.

## Giao diện Console

![Console khi chưa có lượt chạy](docs/images/console.png)

Ảnh minh họa giao diện cấu hình ở trạng thái chưa chạy. Các giá trị mặc định trong ảnh chỉ dùng để minh họa.

## Mã nguồn và chạy thử

[API/backend](internal/server/), [cài đặt limiter](internal/limiter/), [load generator](cmd/loadgen/) và [scripts phân tích/kiểm tra](scripts/) là các phần chính. Hướng dẫn lệnh chạy prototype, unit checks và monitoring demo ở [tái lập](docs/TAI_LAP.md).

```bash
docker compose up -d --build --wait
curl -i -X POST -H 'X-Client-ID: buyer-1' http://localhost:8080/work
curl http://localhost:18083/metrics
docker compose down
scripts/verify.sh
```

`X-Client-ID` là nhãn workload, không phải xác thực. Chạy test và prototype không tái lập các số liệu thí nghiệm đã công bố. Các raw trace, logs môi trường, archive và tài liệu cá nhân đã được loại khỏi phiên bản công khai; các bảng tổng hợp giữ lại kết quả cần cho phần trình bày nhưng không đủ để tính lại từng con số độc lập.
