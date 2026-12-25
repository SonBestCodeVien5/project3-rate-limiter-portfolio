# Script trong repository

Script được giữ cùng mã nguồn để chạy unit checks, xem topology demo hoặc phân tích input do người vận hành cung cấp. Việc có runner trong source tree không có nghĩa các phép đo cũ được chạy lại hoặc có thêm evidence mới.

## Dependencies

- `verify.sh`: Go 1.26.1+, Bash, Python 3 standard library, GNU `timeout`, `flock`; Node.js chạy thêm test giao diện nếu có. Docker Compose được kiểm tra nếu cài đặt sẵn.
- Script pilot/outage: Docker Compose v2 với Docker daemon, `curl`, GNU `timeout`, `flock`, Bash, Go để build load generator.
- Script monitoring helper: Python standard library; stack dashboard còn cần các service Compose trong `deploy/monitoring/`.

Không cần Python package bên ngoài để chạy unit checks. Go module lần đầu cần cache dependency hoặc truy cập để tải module.

## Kiểm tra

```bash
scripts/verify.sh
```

Phạm vi và điều kiện môi trường xem [hướng dẫn tái lập](../docs/TAI_LAP.md).

## Mã nguồn phân tích và demo

- `analyze.py`, `analyze-t10.py`: phân tích summary/trace và kiểm tra các điều kiện dữ liệu.
- `report-study.py`: tạo báo cáo lượt chạy từ input artifacts do người vận hành cung cấp.
- `render-topology.py`: xuất sơ đồ topology từ cấu hình.
- `check-study-quality.py`, `check-gate-quality.py`: kiểm tra chất lượng dữ liệu.
- `console-monitoring.py`, `console-redis-fault.py`: hỗ trợ demo monitoring/Redis fault theo cấu hình local.
- `observe-clock.py`, `plot-calibration.py`: công cụ calibration và quan sát clock.

## Runner có thể tạo tải

`research-pilot.sh`, `pilot-matrix.sh`, `redis-outage.sh`, `run-study.py` và `run-measurement-gate.sh` có thể khởi tạo Docker Compose hoặc gửi tải. Reference manifests trong [thư mục protocol](../docs/experiments/README.md) có cờ thực thi tắt; chúng giữ cấu trúc fixture cho test, không mở gate để đo. Bảng tổng hợp trong [kết quả](../docs/BANG_KET_QUA.md) là bản trình bày; raw trace, logs, manifest evidence và archive không nằm trong bản công khai nên không thể tính lại từng giá trị độc lập từ repo này.
