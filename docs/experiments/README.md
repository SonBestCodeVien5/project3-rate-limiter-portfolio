# Cấu hình thí nghiệm được giữ lại

Hai manifest trong thư mục này là cấu hình tham chiếu dùng để kiểm tra logic analyzer và runner; các nhãn version là phiên bản protocol lưu trong code, không phải task đang mở. Các trường thực thi đã bị tắt; chúng không cho phép chạy lại benchmark. Chỉ giữ các biến cấu hình và cấu trúc planned run cần cho test suite. Tên máy, log, archive, trace và dữ liệu lượt chạy không được phát hành.

Các file `manifest.json` mô tả workload, topology, repetitions và cấu trúc run. Chúng không chứa kết quả lượt chạy. Bảng tổng hợp để đọc kết quả nằm ở [bảng 46 cấu hình](../BANG_KET_QUA.md); giới hạn tái lập do thiếu raw evidence được ghi ở [tóm tắt kết quả](../KET_QUA.md).
