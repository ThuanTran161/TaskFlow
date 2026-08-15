# Đánh giá khả năng đưa TaskFlow vào vận hành

**Có thể tích hợp vào staging. Chưa nên chuyển lưu lượng thật sang TaskFlow.** Phạm vi đánh giá là bản Java 21 chạy trên Docker cục bộ, một ứng dụng tin cậy, Redis riêng và handler tạo CSV. Chưa có kết quả nghiệm thu với hạ tầng, dữ liệu và yêu cầu độ trễ của ứng dụng đích.

## Bằng chứng

| Câu hỏi | Kết quả cục bộ | Cách kiểm tra lại |
| --- | --- | --- |
| Các kiểm thử tự động có đạt không? | 10 kiểm thử nhanh và 24 kiểm thử tích hợp đều đạt, gồm Redis Cluster và chuyển giao có kiểm soát. Kiểm thử JWT, SSE và STOMP cũng đạt. | [Quy trình kiểm tra](production.md#1-build-and-reuse) |
| Worker có tự giảm tải và phục hồi không? | Khi handler báo quá tải, giới hạn giảm từ 4 xuống 2 rồi trở về 4 khi có đủ nhu cầu. Job gặp lỗi thành công ở lần thử thứ hai. | [Kiểm thử với Redis](../taskflow-tests/src/test/java/io/github/thuantran161/taskflow/FlowIT.java) |
| Ứng dụng Java khác có dùng được SDK không? | Ứng dụng Maven độc lập gửi job hẹn giờ. API đọc được trạng thái và worker tạo CSV đúng nội dung. | [Ứng dụng mẫu](../samples/consumer/pom.xml) và [bài kiểm tra phát hành](../scripts/check-release.mjs) |
| Các dịch vụ có chạy được với quyền hạn chế không? | Ba image chạy bằng UID 10001 với hệ thống tệp gốc chỉ đọc. API xác thực JWT. API, worker và scheduler yêu cầu quyền truy cập metrics. | [Dockerfile](../Dockerfile), [kiểm tra phân quyền](../scripts/check-auth.mjs) |
| Redis dừng thì hệ thống phản ứng thế nào? | API vẫn sống (200), báo chưa sẵn sàng (503) và trả 503 khi nhận yêu cầu hợp lệ. Sau khi Redis khởi động lại, job chờ được xử lý và khóa chống trùng vẫn trả mã job cũ. | [Diễn tập khởi động lại](../scripts/check-release.mjs) |
| Nếu chỉ còn bản sao RDB thì mất gì? | Khởi động lại có kiểm soát với AOF giữ cả hai job chờ. Redis thứ hai nạp RDB có hai job đã xong, một job chờ và khóa chống trùng tương ứng. Job gửi sau thời điểm sao lưu vắng mặt. | [Diễn tập khôi phục](../scripts/check-release.mjs) |
| Worker dừng sau khi ghi tệp thì sao? | 1.000 job tạo đúng 1.000 tệp, có 4 lượt chạy bổ sung. Giao lặp vẫn có thể xảy ra. | [Demo phục hồi](failure-scenarios/demo.json) |
| Đủ nhanh cho hệ thống đích chưa? | Bốn lượt 10.000 job hoàn thành, không có lỗi. Với 4 worker và điều chỉnh tự động, p95 là 14,025 giây cho platform và 14,549 giây cho virtual. Đây là thời gian từ lúc tạo job tới khi hoàn tất trong một đợt dồn tải. | [Số đo và giới hạn](benchmarks/README.md#current-controller) |

## Điều kiện trước khi nhận lưu lượng thật

1. **Bản phát hành.** Đóng gói phiên bản cố định thay cho `0.1.0-SNAPSHOT`, lưu artifact và digest image đã kiểm tra, rà soát phụ thuộc và chuẩn bị bản có thể quay lui. Thay worker tạo CSV bằng handler của ứng dụng.
2. **Dữ liệu và quyền truy cập.** Dùng TLS, thông tin xác thực riêng theo vai trò, Redis ACL và nơi lưu bí mật của hạ tầng đích. Bài kiểm tra dùng mật khẩu tạm và mạng cục bộ. `jobs.read` cho phép đọc trạng thái trong phạm vi ứng dụng. Nếu có nhiều khách hàng không cùng quyền, tách miền tin cậy hoặc bổ sung kiểm tra quyền sở hữu trước khi mở API.
3. **Độ bền và phục hồi.** Chốt mức mất dữ liệu tối đa (RPO) và thời gian phục hồi tối đa (RTO). Diễn tập mất máy đột ngột, chuyển Redis sang replica, khôi phục dữ liệu nghiệp vụ, đối soát job chưa rõ kết quả và quay lui trên môi trường đích. Kiểm tra lại cả tệp và biên nhận ở hệ thống ngoài Redis. Thư mục CSV tạm trong bài thử không tồn tại sau khi container dừng.
4. **Chống ghi trùng.** Chạy handler thật với cùng khóa nghiệp vụ nhiều lần, kể cả sau khi dịch vụ đích đã ghi thành công nhưng worker chưa ACK. Xác minh chỉ có một thay đổi tại đích. Redis bảo vệ quyền chốt trạng thái job, còn hệ thống đích phải bảo vệ tác động nghiệp vụ.
5. **Tải và vận hành.** Chốt p95, p99, tuổi job chờ và tỷ lệ lỗi chấp nhận được. Chạy tải kéo dài với handler thật, đo giới hạn kết nối của hệ thống đích, đặt `TASKFLOW_MAX_OUTSTANDING` nhất quán và thử cảnh báo khi hết worker, scheduler dừng, DLQ tăng hoặc Redis gần đầy. API báo sẵn sàng vẫn có thể có hàng đợi không được xử lý.

## Phạm vi triển khai đầu tiên

Ưu tiên một queue riêng cho báo cáo nội bộ có thể tạo lại, dùng dữ liệu thử và hạn mức thấp. Chỉ chuyển một phần lưu lượng sau khi đạt các điều kiện trên. Nếu vượt ngưỡng đã thống nhất, dừng producer mới, đối soát job đang chạy và chuyển về đường xử lý trước đó. Tránh cho hai đường cùng ghi một tác động khi chưa có cơ chế chống trùng chung.

Xem [lệnh kiểm tra, quy trình triển khai và quay lui](production.md).
