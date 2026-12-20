# TaskFlow qua ba sơ đồ

[Bản trình bày tiếng Việt · PDF 3 trang](TaskFlow.vi.pdf) · [English presentation · 3-page PDF](TaskFlow.en.pdf)

Mở PDF để trình chiếu, dùng SVG để phóng to hoặc PNG để chèn vào báo cáo. Chạy `node scripts/diagrams.cjs` từ thư mục gốc để dựng lại SVG. Để xuất thêm PNG, cài `npm install --prefix .tools/diagrams @resvg/resvg-js@2.6.2` và chạy `node scripts/diagrams.cjs --png`.

| Sơ đồ | Tiếng Việt | English |
| --- | --- | --- |
| Kiến trúc hệ thống | [SVG](architecture.vi.svg) · [PNG](architecture.vi.png) | [Architecture](architecture.en.svg) |
| Vòng đời và phục hồi job | [SVG](job-lifecycle.vi.svg) · [PNG](job-lifecycle.vi.png) | [Job lifecycle](job-lifecycle.en.svg) |
| Luồng tạo báo cáo CSV | [SVG](report-sequence.vi.svg) · [PNG](report-sequence.vi.png) | [Report sequence](report-sequence.en.svg) |

Để dựng cả hai PDF trên máy đã cài Edge, chạy `npm install --prefix .tools/diagrams playwright-core@1.55.0` rồi chạy `node scripts/diagrams.cjs --pdf`. Công cụ kiểm tra khung chữ và số trang khi xuất.

## 1. Thành phần nào xử lý job?

![Hai đường gửi job, Redis, worker và scheduler](architecture.vi.svg)

Ứng dụng gọi REST API hoặc dùng SDK Java trong mạng tin cậy. Worker chủ động lấy việc từ Redis. Scheduler đưa cả job hẹn giờ lẫn job chờ thử lại vào hàng đợi khi đến hạn. Vì vậy, ngay cả hàng đợi chỉ nhận job chạy ngay cũng cần scheduler nếu có retry.

Khi cả ba mức ưu tiên đều có việc, mỗi vòng cấp phát gồm 6 lượt HIGH, 3 lượt NORMAL và 1 lượt LOW. Redis bỏ qua mức đang trống. Các worker có thể hoàn thành công việc theo thứ tự khác.

## 2. Điều gì xảy ra khi worker gặp sự cố?

![Các nhánh thành công, thử lại, lỗi vĩnh viễn và nhận lại job](job-lifecycle.vi.svg)

[Worker](../../taskflow-worker/src/main/java/io/github/thuantran161/taskflow/worker/Worker.java) giữ một chỗ trống trước khi đọc job. Redis cấp quyền xử lý có thời hạn (lease) cho từng lần chạy. Nếu worker dừng giữa chừng, bản ghi chưa được xác nhận vẫn nằm trong danh sách chờ của Redis Streams.

Khi một worker nhận lại bản ghi, [mã Lua](../../taskflow-redis/src/main/resources/lua/jobs.lua) kiểm tra lease. Nếu lease cũ còn hiệu lực, Redis trả bản ghi cho chủ cũ. Nếu lease hết hạn và job còn lượt thử, Redis tăng phiên bản thực thi. Kết quả từ phiên bản cũ sẽ bị từ chối. Khi hết lượt, job vào hàng đợi lỗi (DLQ) hoặc chuyển thành `FAILED` nếu đã tắt DLQ.

## 3. Vì sao đã có tệp mà job vẫn đang chạy?

![Trình tự từ lúc gửi yêu cầu HTTP đến lúc tra cứu báo cáo thành công](report-sequence.vi.svg)

Sơ đồ minh họa một lần chạy thành công. HTTP `202` xác nhận hệ thống đã nhận yêu cầu. Worker có thể bắt đầu ngay khi job vào hàng đợi, kể cả trước khi ứng dụng nhận phản hồi HTTP.

[ReportWorker](../../taskflow-examples/src/main/java/io/github/thuantran161/taskflow/examples/ReportWorker.java) công bố tệp trước khi xác nhận với Redis. Nếu worker dừng giữa hai bước này, lần chạy sau dùng lại `effectKey` để tìm và so sánh tệp. Khóa này giữ nguyên cả khi phát lại job từ DLQ. Với hệ thống đích khác, handler cũng cần cơ chế tương đương để tránh ghi trùng.

Xem [hướng dẫn chạy demo](../../README.md#run-the-recovery-demo) và [kết quả kiểm thử phục hồi](../failure-scenarios/demo.json).
