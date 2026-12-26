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

Dừng bản demo cơ bản bằng `docker compose down` nếu đang chạy vì hai bản dùng chung cổng. Chỉ dùng Docker daemon tin cậy trong lab. Alloy được cấp quyền truy cập Docker socket, kể cả khi gắn ở chế độ chỉ đọc. Trên Linux, so sánh `stat -c %g /var/run/docker.sock` với `group_add` của Alloy trong `compose.observability.yaml`. Nếu khác, thay 1001 bằng GID thực trên máy để Alloy đọc log. Không mở quyền socket cho mọi người.

Trong Bash tại thư mục gốc, tạo mật khẩu Grafana bằng OpenSSL ở lần đầu và giữ lại cho các lần tiếp theo.

```bash
mkdir -p .secrets artifacts/monitoring/console-targets
chmod 700 .secrets
export GRAFANA_ADMIN_PASSWORD_FILE="$PWD/.secrets/grafana_admin_password"
if [[ ! -e "$GRAFANA_ADMIN_PASSWORD_FILE" && ! -L "$GRAFANA_ADMIN_PASSWORD_FILE" ]]; then
  (umask 077 && openssl rand -base64 32 > "$GRAFANA_ADMIN_PASSWORD_FILE") &&
    chmod 444 "$GRAFANA_ADMIN_PASSWORD_FILE"
fi
monitor=(docker compose -p project3-monitoring-demo -f compose.yaml -f compose.observability.yaml)
"${monitor[@]}" config --quiet && "${monitor[@]}" up -d --build --wait
"${monitor[@]}" ps
```

Mở [Grafana](http://localhost:13000) bằng tài khoản `admin` và mật khẩu trong tệp vừa tạo. Tìm dashboard Project 3. Kiểm tra các đích thu thập trên [Prometheus](http://localhost:19090/targets). Stack này theo dõi các dịch vụ demo cố định. Trạng thái container đang chạy chưa xác nhận dữ liệu đã tới dashboard.

Để dừng trong cùng phiên Bash, chạy `"${monitor[@]}" down`. Lệnh giữ lại volume Grafana. Nếu mở phiên mới, khai báo lại biến mật khẩu và mảng `monitor` trước khi dừng.

## Giới hạn tái lập kết quả nghiên cứu

`docs/BANG_KET_QUA.md` lưu bảng kết quả đã phân tích. Việc chạy prototype hoặc test suite không tái tạo các phép đo đợt đo HTTP chính. Bản công khai thiếu trace từng yêu cầu và hồ sơ môi trường gốc. Muốn đối chiếu một lần đo mới, cần ghi lại phiên bản mã, cấu hình tải, số API, thời gian đo và cách tổng hợp.

Bảng hiển thị median (min–max) trên ba lượt. Goodput chia legitimate success cho thời gian bao gồm drain. Percentile latency được tính riêng theo lượt rồi tổng hợp, không tính từ trace gộp. Ô trống biểu thị chỉ số không đo hoặc không áp dụng.
