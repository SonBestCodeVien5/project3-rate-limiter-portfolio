# Tái lập và kiểm tra

## Môi trường

- Go 1.26.1 trở lên
- Docker Compose v2
- `curl`, Bash, GNU `timeout`, `flock`, Python 3; Node.js để chạy kiểm tra giao diện Console
- Các module Go trong `go.mod`/`go.sum`; cần cache module hoặc kết nối để tải lần đầu

## Kiểm tra mã nguồn

Từ thư mục gốc:

```bash
scripts/verify.sh
```

Script kiểm tra định dạng Go, `go vet`, race tests, build, cú pháp shell, unit checks Python/Node và cấu hình Compose nếu Docker Compose có sẵn. Python checks chỉ dùng standard library. HTTP unit tests cần mở listener localhost; `scripts/verify.sh` không khởi chạy stack, benchmark, tải đo hoặc Redis outage. Có thể chạy riêng:

```bash
go test ./...
```

## Chạy prototype

```bash
docker compose up -d --build --wait
curl -i -X POST -H 'X-Client-ID: buyer-1' http://localhost:8080/work
curl http://localhost:18083/metrics
docker compose down
```

Compose mặc định khởi chạy Redis, Nginx, hai API instance và backend mô phỏng. Các biến cấu hình gồm algorithm, mode, quota, backend capacity và service time được khai báo trong `compose.yaml`.

## Chạy monitoring demo tùy chọn

Dùng stack base trước; cấu hình monitoring dùng chung một số port. Cần `openssl` để tạo file mật khẩu cục bộ (không đưa vào Git), rồi đặt `GRAFANA_ADMIN_PASSWORD_FILE` trỏ tới file đó. Cấu hình overlay nằm ở `compose.observability.yaml`; dashboard, Prometheus, Loki và Alloy nằm trong `deploy/monitoring/`. Docker socket được mount cho Alloy, vì vậy chỉ dùng với Docker daemon tin cậy trong lab.

## Giới hạn tái lập kết quả nghiên cứu

`docs/BANG_KET_QUA.md` lưu bảng kết quả đã phân tích. Việc chạy prototype hoặc test suite không tái tạo các phép đo đợt đo HTTP chính. Các lượt formal đã hoàn tất và ngân sách đo đã dùng; không dùng runner trong repository này để tuyên bố tái lập baseline cũ hoặc so sánh với số công bố nếu chưa có protocol, revision, môi trường và evidence mới được phê duyệt riêng.

Bảng hiển thị median (min–max) trên ba lượt. Goodput chia legitimate success cho thời gian bao gồm drain. Percentile latency được tính riêng theo lượt rồi tổng hợp, không tính từ trace gộp. Empty cell là không đo/không áp dụng, không phải zero.
