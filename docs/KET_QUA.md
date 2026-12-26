# Kết quả và giới hạn

## Bài toán

Traffic tăng đột biến hoặc bị lạm dụng có thể làm backend dùng chung quá tải, kéo dài độ trễ và làm client hợp lệ gặp lỗi. Đề tài kiểm tra liệu rate limiter phân tán có thể giảm áp lực backend trong workload mô phỏng hay không, đồng thời quan sát tradeoff giữa Fixed Window (FW), Token Bucket (TB), local state và Redis shared state.

## Phương pháp

Thí nghiệm HTTP dùng workload và topology đã khóa. Phần phân tích offline tổng hợp 138 lượt hợp lệ trên 46 cấu hình, mỗi cấu hình có ba lượt. Các cấu hình bao gồm normal, mixed, burst, sweep 50/180/250 RPS qua 1/2/4 API instance và một thử nghiệm Redis outage với fail-open/fail-closed. Mỗi cell có `median (min–max)` qua ba lượt; đây là thống kê mô tả, không phải confidence interval. p50/p95/p99 được tính theo từng lượt trước khi tổng hợp. Không có kiểm định ý nghĩa thống kê.

Xem [bảng kết quả đầy đủ](BANG_KET_QUA.md) để tra mọi cell, metric và điều kiện. Goodput là số legitimate request thành công chia cho thời gian có drain. Backend overload là số request bị backend từ chối do vượt capacity, không phải latency hay tỷ lệ.

## Kết quả chính

| Quan sát | Kết quả median | Cách diễn giải |
| --- | ---: | --- |
| Mixed, không limiter | 1 575 backend overload; 7.822 legitimate request/s | Mốc trong workload mô phỏng |
| Mixed, Redis TB | 12 backend overload; 19.924 legitimate request/s | Overload thấp hơn khoảng 99.2% so với mốc trên trong workload này |
| Scaling ở 250 RPS | Goodput xấp xỉ 191 request/s; khoảng 1 750 overload trên 7 500 backend arrivals mỗi lượt | Backend mô phỏng là bottleneck; chưa chứng minh API scaling |
| Redis outage, fail-open | Availability trong pha pause là 1.000 | Request tiếp tục tới backend; không chứng minh production HA |
| Redis outage, fail-closed | Availability trong pha pause là 0.000 | Request bị từ chối khi không thể kiểm tra quota |
| Hồi phục ổn định sau unpause | Median 4 000 ms cho cả hai policy | Theo tiêu chí cửa sổ đo khóa trước; first success là metric riêng |

Trong mixed workload, mode/thuật toán tạo kết quả khác nhau; dữ liệu không xác lập một cấu hình thắng phổ quát. Mục tiêu là giữ backend trong capacity mô phỏng và đo legitimate goodput, không đo doanh thu, SLO production hoặc traffic thật.

## Correctness và giới hạn bằng chứng

- Correctness của Fixed Window trong thí nghiệm HTTP vẫn **inconclusive**: trace được lưu không chứng minh đã capture mọi request có thể thuộc một quota window. Không tính trạng thái này là pass.
- Một phép kiểm chứng riêng gọi trực tiếp limiter ở quota 20 request/1 s đã đạt quota, reset qua boundary và concurrency gần cạn cho Local và Redis. Phép thử hẹp đó không thay kết luận của thí nghiệm HTTP và không khái quát sang mọi policy.
- Các bảng Redis network là tổng TCP counters, gồm workload, sampler, healthcheck và thao tác admin; không phải bytes/request của limiter. Pha outage không có sample tài nguyên Redis.
- Backend và workload là mô phỏng, mọi thành phần chạy trong môi trường thử nghiệm cục bộ, và mỗi cell chỉ có ba lượt. Tác động kinh doanh của flash sale là giả định.
- Một kiểm thử atomicity riêng là nguồn evidence độc lập. Test cho phép đúng 2/16 request đồng thời khi quota còn hai đơn vị và control non-atomic được dựng barrier để tạo overshoot; hai hồ sơ ghi checksum khác nhau và thiếu bản chụp độc lập của mã đã chạy. Vì vậy chưa thể xác minh chính xác phiên bản của phép thử này.

## Kết luận và hướng tiếp theo

Trong phạm vi testbed đã đo, limiter giảm backend overload và tăng legitimate goodput trong mixed workload. Kết quả 250 RPS bị giới hạn bởi backend mô phỏng; Fixed Window correctness từ trace HTTP chưa được kết luận. Có thể cải thiện bằng cách ghi rõ điều kiện capture/correctness, tăng số lần lặp trong một nghiên cứu mới, và đánh giá trên backend phù hợp hơn. Những việc đó là hướng tiếp theo, không phải kết quả hiện tại. Dashboard, Sliding Window, gateway hay HA production nằm ngoài baseline.

## Evidence và giới hạn kiểm chứng

Raw trace, logs theo máy, archives và manifest từng lượt được lược khỏi bản công khai vì có thể chứa đường dẫn cục bộ, hostname, container/network metadata; các tệp đó cũng không cần cho phần trình bày kết quả. Hai manifest tham chiếu nhỏ phục vụ test chỉ giữ cấu hình workload và cấu trúc lượt, không chứa run evidence và có tắt cờ thực thi. Vì vậy bảng giữ lại metric và kết luận chính nhưng không đủ dữ liệu để tính lại từng con số từ raw trace.
