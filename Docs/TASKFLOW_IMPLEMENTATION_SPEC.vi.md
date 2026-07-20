[English](TASKFLOW_IMPLEMENTATION_SPEC.md)

# TaskFlow — Đặc tả triển khai dành cho tác nhân lập trình

> **Loại dự án** — Hạ tầng backend, framework xử lý tác vụ phân tán
> **Công nghệ** — Java 21, Redis Streams, Maven, Docker Compose
> **Trạng thái** — Đã triển khai Phase 0–8 và phần mở rộng mục 19. Đã kiểm thử cục bộ. Xem [hướng dẫn build](../README.md).

Đọc tài liệu trước khi sửa mã. Bản tiếng Anh là bản tham chiếu khi hai bản có chênh lệch. Triển khai theo từng giai đoạn nhỏ có thể kiểm thử.

## 1. Tầm nhìn sản phẩm

TaskFlow là framework xử lý công việc nền phân tán bằng Java 21 và Redis Streams. Mục tiêu là giao việc ít nhất một lần, chuyển trạng thái nguyên tử, phục hồi sau sự cố và theo dõi được từng lần chạy.

Ví dụ, ứng dụng gửi yêu cầu tạo báo cáo rồi trả ngay mã công việc (job ID). Một tiến trình xử lý (worker) tạo báo cáo độc lập. Người dùng có thể tra cứu kết quả sau khi kết nối HTTP ban đầu đóng. TaskFlow chịu trách nhiệm giao việc và phục hồi. Ứng dụng chịu trách nhiệm tạo báo cáo an toàn khi cùng một yêu cầu được xử lý nhiều lần.

Sản phẩm chính là framework có thể tái sử dụng. Ứng dụng mẫu dùng để chứng minh khả năng tích hợp.

[Kiến trúc](diagrams/architecture.vi.svg) · [Vòng đời và phục hồi job](diagrams/job-lifecycle.vi.svg) · [Luồng tạo báo cáo CSV](diagrams/report-sequence.vi.svg)

### 1.1 Mục tiêu thiết kế

1. Chốt vòng đời job và cách xử lý sự cố trước khi tối ưu tốc độ.
2. Chấp nhận giao lặp sau lỗi. Không cam kết thực thi đúng một lần.
3. Chống gửi trùng từ producer. Handler hoặc hệ thống đích vẫn phải bảo đảm tính lũy đẳng (idempotency) của tác động bên ngoài.
4. Mở rộng ngang bằng nhiều worker cùng nhóm tiêu thụ Redis Stream.
5. Thu hồi và xử lý các job bị bỏ dở.
6. Theo dõi độ sâu hàng đợi, kết quả, số lần thử lại, sức khỏe worker và độ trễ.
7. Core độc lập với Spring Boot.
8. Kiểm thử tích hợp bằng Redis thật, ưu tiên Testcontainers.

### 1.2 Ngoài phạm vi bản đầu

Chưa hỗ trợ đảm bảo đúng một lần, sao chép đa vùng, Redis Cluster, cơ sở dữ liệu job thứ hai, tự viết broker, giao thức riêng, Kafka, RabbitMQ, Kubernetes operator, tự động co giãn, dashboard web, mã tùy ý do người dùng gửi, workflow/DAG, giao dịch phân tán hay hệ thống phân quyền hoàn chỉnh. Hoãn ưu tiên, cron, giới hạn tốc độ và hủy job. Tránh tạo lớp trừu tượng khi chưa có nhu cầu.

### 1.3 Trọng tâm sản phẩm và tính năng bổ sung

[JobRunr](https://www.jobrunr.io/en/documentation/) đã hỗ trợ lập lịch, thử lại và giám sát trên JVM. BullMQ có cơ chế [phục hồi job bị đình trệ](https://docs.bullmq.io/guide/jobs/stalled) và [chống gửi trùng](https://docs.bullmq.io/guide/jobs/deduplication). Nếu cần bộ lập lịch trưởng thành, hãy đánh giá các công cụ sẵn có trước.

Sản phẩm chính là framework xử lý job nền phân tán cho Java. Luồng chuẩn là gửi qua SDK hoặc HTTP, vào hàng đợi ngay hoặc theo lịch, chạy trên nhiều worker có giới hạn đồng thời, tra cứu kết quả và theo dõi vận hành. Thử lại có backoff, DLQ, chống gửi trùng, phục hồi sau sự cố và dừng an toàn là chức năng cốt lõi. Đánh giá framework bằng khả năng hoàn thành luồng này khi vận hành bình thường, quá tải và gặp lỗi.

Bộ JUnit ở mục 12.5 là tiện ích bổ sung cho nhóm muốn kiểm tra handler khi job bị giao lặp. Chỉ thêm taskflow-tests vào phạm vi test khi cần. Core, SDK, API, worker và scheduler phải hoạt động đầy đủ khi không có tiện ích này. Kiểm thử độ tin cậy nội bộ của framework vẫn bắt buộc. Chỉ kết luận về tính mới hay hiệu năng khi có dữ liệu so sánh.

## 2. Lựa chọn công nghệ

Giữ cấu hình cơ sở dưới đây trừ khi có bằng chứng không tương thích. Ghi lý do khi thay đổi hoặc thêm thư viện.

| Thành phần | Lựa chọn và lưu ý |
|---|---|
| Runtime và build | Java 21 LTS, Maven đa module, cố định phiên bản plugin và thư viện |
| Đồng thời | ExecutorService, đo virtual threads trước khi chọn mặc định |
| Redis | Lettuce với API đồng bộ hoặc bất đồng bộ được hỗ trợ |
| Giao việc | Redis Streams và Consumer Groups |
| Trì hoãn | Sorted Set và Lua chuyển job đến hạn vào Stream |
| Metadata | Redis Hash cho trạng thái, lượt chạy, thời gian và tóm tắt lỗi |
| HTTP | Spring Boot 4.2 cho API quản trị và gửi job |
| Dữ liệu | Jackson JSON, quản lý phiên bản schema khi phù hợp |
| Kiểm thử | JUnit 6, Testcontainers, Redis và PostgreSQL thật |
| Đo hiệu năng | JMH cho mã cô lập, công cụ riêng cho toàn hệ thống |
| Giám sát | Micrometer, Prometheus, giới hạn số tổ hợp nhãn |
| Chạy cục bộ | Docker Compose cho Redis, API, worker, scheduler và tùy chọn Prometheus/Grafana |
| Nhật ký | SLF4J và Logback, ưu tiên log có cấu trúc |

### 2.1 Ràng buộc Java

Java 21 hỗ trợ chính thức virtual threads. Không mặc định chúng tăng tốc tác vụ nặng CPU. Giới hạn số tác vụ dùng nhiều tài nguyên và số lời gọi đồng thời tới dịch vụ đích. Tránh tính năng preview hoặc ghi rõ khi sử dụng.

## 3. Kiến trúc tổng thể

``` text
              Java producer       External producer
                   |                      |
               Java SDK               REST API
                   +----------+-----------+
                              |
                    JobSubmissionService
                     Core storage ports
                       Redis adapter
                            |
              +-------------v--------------+
              |            Redis           |
              |                            |
              |  Streams: ready jobs       |
              |  Sorted Set: delayed jobs  |
              |  Hashes: job metadata      |
              |  Hash/Set: idempotency     |
              |  Consumer Groups: workers  |
              +-------------+--------------+
                            |
                  Worker processes (N)
                 /          |           \
           Worker A     Worker B     Worker C
              |             |            |
          Handler       Handler       Handler
              \             |            /
                 ACK / retry / fail
                            |
                 Job state + metrics
```

### 3.1 Mô hình tiến trình

API nhận và tra cứu job. Worker chạy handler đã đăng ký. Scheduler chuyển job đến hạn sang Stream. Có thể dùng chung ứng dụng và tách bằng lệnh hoặc profile khi phát triển, nhưng cả ba vai trò phải chạy riêng được.

### 3.2 Thành phần

- TaskFlowClient cung cấp SDK. TaskFlowServer cung cấp REST API.
- JobSubmissionService dùng chung cho kiểm tra dữ liệu, gửi và đặt lịch. SDK trực tiếp cần quyền truy cập Redis đáng tin cậy.
- TaskFlowWorker điều phối handler. TaskFlowScheduler duyệt job đến hạn.
- JobRepository chỉ đọc trạng thái và lịch sử. JobExecutionStore thực hiện các thay đổi nguyên tử. DeliverySource giới hạn đầu vào và thu hồi bản ghi đang chờ.
- RetryPolicy quyết định thử lại và thời gian chờ. RecoveryService thu hồi việc bị bỏ dở. MetricsRecorder ghi chỉ số. TaskRegistry ánh xạ loại tác vụ tới handler.

## 4. Cấu trúc mã nguồn

Dùng Maven đa module. Giữ quy ước tên hiện hữu nếu kho đã có cấu trúc.

``` text
taskflow/
├── pom.xml
├── README.md
├── scripts/
├── LICENSE
├── .gitignore
├── docker-compose.yml
├── .env.example
├── Docs/
│   ├── TASKFLOW_IMPLEMENTATION_SPEC.md
│   ├── TASKFLOW_IMPLEMENTATION_SPEC.vi.md
│   ├── architecture.md
│   ├── job-lifecycle.md
│   ├── delivery-semantics.md
│   ├── failure-recovery.md
│   ├── benchmark-plan.md
│   └── decisions/
├── taskflow-core/
│   └── src/main/java/.../{model,handler,policy,exception,port,service}/
├── taskflow-redis/
│   └── src/main/java/...
├── taskflow-sdk/
│   └── src/main/java/...
├── taskflow-worker/
│   └── src/main/java/...
├── taskflow-server/
│   └── src/main/java/...
├── taskflow-scheduler/
│   └── src/main/java/...
├── taskflow-examples/
│   └── src/main/java/...
└── taskflow-tests/
    └── src/test/java/...
```

Chiều phụ thuộc từ module sử dụng tới module được dùng.

``` text
consumer -> dependency
redis -> core
sdk, server, worker, scheduler -> core, redis
examples -> sdk, core (worker only for the demo bootstrap)
tests -> modules under test
```

Tránh vòng phụ thuộc. Ghi ADR khi thay đổi sơ đồ. Đặt kiểu dùng chung trong core đến khi có lý do tách module. Core định nghĩa nghiệp vụ và interface, độc lập với Spring, Lettuce và lệnh Redis. Điểm khởi động kết nối các adapter. Module Redis giữ repository, truy cập queue, nạp script và cấu hình.

```java
public interface JobExecutionStore {
    ExecutionLease startExecution(JobDelivery delivery);
    void complete(ExecutionLease lease);
    void scheduleRetry(ExecutionLease lease, Instant retryAt, FailureInfo failure);
    void deadLetter(ExecutionLease lease, FailureInfo failure);
}
```

Mỗi phương thức bao trọn một thay đổi nghiệp vụ. Báo rõ trường hợp mất quyền hoặc chưa xác định được kết quả ghi. Không cho handler tự ACK.

## 5. Trải nghiệm lập trình viên

### 5.1 Đăng ký tác vụ

Dùng handler định kiểu. Có thể bổ sung annotation sau, MVP không bắt buộc reflection.

``` java
public interface TaskHandler<T> {
    TaskResult execute(T payload, TaskContext context) throws Exception;
}
```

Ví dụ minh họa, dịch vụ gửi thư thực tế nằm ngoài core.

``` java
public record EmailPayload(String recipient, String subject, String body) {}

public final class SendEmailHandler implements TaskHandler<EmailPayload> {
    @Override
    public TaskResult execute(EmailPayload payload, TaskContext context) {
        // Demo implementation only. A real email provider is outside the core.
        return TaskResult.success();
    }
}
```

Đăng ký bằng tên ổn định và từ chối tên trùng.

``` java
TaskRegistry registry = TaskRegistry.builder()
    .register("email.send", EmailPayload.class, new SendEmailHandler())
    .build();
```

### 5.2 Gửi tác vụ

``` java
TaskSubmission submission = taskFlowClient.submit(
    TaskSubmissionRequest.builder()
        .taskType("email.send")
        .payload(new EmailPayload(
            "user@example.com",
            "Welcome",
            "Thanks for registering."
        ))
        .queue("default")
        .maxAttempts(3)
        .idempotencyKey("welcome-email:user-123")
        .build()
);

String jobId = submission.jobId();
```

Đặt lịch chạy sau 10 phút.

``` java
taskFlowClient.schedule(request, Duration.ofMinutes(10));
```

Giữ API ban đầu nhỏ và nhất quán. Các ví dụ minh họa hướng thiết kế, chưa cần đủ mọi overload.

### 5.3 Tra cứu

``` java
JobStatus status = taskFlowClient.getJobStatus(jobId);
```

Trả về mã job, loại, queue, trạng thái, số lượt đã dùng và tối đa, thời điểm tạo, hẹn chạy, bắt đầu, hoàn tất và tóm tắt lỗi gần nhất. Ẩn bí mật và nội dung nhạy cảm.

## 6. Mô hình và vòng đời job

### 6.1 Trường dữ liệu

| Trường | Ý nghĩa |
|---|---|
| jobId, taskType, payload, queue | Định danh duy nhất, tên handler ổn định, JSON và hàng đợi |
| workerId, executionVersion | Chủ sở hữu hiện hành và số phiên bản tăng theo từng lần cấp quyền |
| leaseExpiresAt, streamEntryId | Hạn quyền theo giờ Redis và ID bản ghi giao việc |
| recoveryCount, queuedAt | Số lần thay thế lượt bị bỏ dở và thời điểm vào hàng gần nhất |
| originalJobId | Job nguồn khi quản trị viên phát lại |
| status, attempt, maxAttempts | Trạng thái, số lượt đã cấp, giới hạn lượt |
| createdAt, scheduledAt, startedAt, completedAt | Thời điểm tạo, đến hạn, bắt đầu gần nhất và kết thúc |
| idempotencyKey, lastError, traceId | Khóa chống trùng tùy chọn, lỗi đã lọc và mã liên kết tùy chọn |

Lưu UTC, ưu tiên epoch mili giây trong Redis và ISO-8601 UTC trong API.

### 6.2 Trạng thái

``` text
SCHEDULED
    |
    v
QUEUED
    |
    v
RUNNING
  /   \
 v     v
SUCCEEDED  RETRY_WAIT
              |
              v
           QUEUED

RUNNING -> RUNNING (expired lease, replacement execution)
RUNNING -> FAILED (permanent failure or exhausted budget, DLQ disabled)
RUNNING -> DEAD_LETTER (same conditions, DLQ enabled by default)
```

Có thể thêm CANCELLED sau khi vòng đời ổn định. Danh sách PEL của Redis ghi nhận bản tin đang chờ ACK. Trạng thái nghiệp vụ nằm trong Hash. Cần đối chiếu cả hai khi phục hồi.

### 6.3 Quy tắc chuyển trạng thái

Chỉ ACK khi kết quả hoặc lịch thử lại đã được ghi an toàn trong cùng thao tác có kiểm tra điều kiện. Xác thực trạng thái và bản ghi giao việc. Dùng Lua hoặc thao tác nguyên tử tương đương khi thay đổi nhiều khóa. Nếu bổ sung Redis Cluster sau này, xem xét ràng buộc hash slot.

### 6.4 Bảng chuyển trạng thái và cách đếm lượt

| Từ | Đến | Điều kiện |
|---|---|---|
| Mới | QUEUED hoặc SCHEDULED | Chấp nhận nguyên tử, chạy ngay hoặc đặt lịch |
| SCHEDULED hoặc RETRY_WAIT | QUEUED | Đến hạn theo Redis |
| QUEUED | RUNNING | Đúng chủ bản ghi pending và còn lượt |
| RUNNING | RUNNING | Quyền cũ hết hạn, cấp phiên bản và lượt mới |
| RUNNING | SUCCEEDED | Chủ hiện hành báo thành công |
| RUNNING | RETRY_WAIT | Có thể thử lại và còn lượt |
| RUNNING | DEAD_LETTER hoặc FAILED | Lỗi vĩnh viễn hoặc hết lượt, kể cả lượt cuối hết hạn |
| QUEUED | DEAD_LETTER hoặc FAILED | Payload sai hoặc loại tác vụ không hỗ trợ trước khi chạy |

Bật DLQ mặc định thì dùng DEAD_LETTER, tắt thì dùng FAILED. Cấm mọi chuyển đổi khác, giữ nguyên trạng thái cuối. Bản tin không đọc được mã job phải vào DLQ cách ly kèm ID nguồn và lý do đã lọc trước ACK.

Khởi tạo attempt bằng 0. Mỗi lần Redis cấp quyền chạy tăng đúng một lượt, kể cả lượt thay thế. Chết trước khi cấp quyền không mất lượt. Chết sau khi cấp vẫn mất lượt dù handler chưa chạy. maxAttempts tính cả lượt đầu, độc lập số lần Redis giao tin. Hết hạn lượt cuối thì kết thúc lỗi. Mất phản hồi Redis cần đối chiếu trước khi ghi lại, không tự tính thêm lượt hay quy lỗi cho handler. Giao ít nhất một lần phụ thuộc độ bền, tính sẵn sàng và ngân sách lượt chạy. Không đảm bảo handler hoàn thành thành công.

## 7. Mô hình Redis

Dùng tiền tố cấu hình được, mặc định taskflow.

``` text
taskflow:jobs:<jobId>                 HASH
taskflow:stream:<queue>               STREAM
taskflow:delayed:<queue>              ZSET
taskflow:dedupe:<hashOfKey>           STRING or HASH
taskflow:dead:<queue>                 STREAM
taskflow:workers:<workerId>           HASH
taskflow:history:<jobId>              bounded execution history
taskflow:metrics:<timeBucket>         HASH (optional; prefer Prometheus for metrics)
```

### 7.1 Redis Streams

Mỗi queue có một Stream và một consumer group ổn định. Tạo nhóm từ 0-0 với MKSTREAM để nhận cả job gửi trước khi worker khởi động. Mỗi tiến trình có tên consumer riêng. Dùng XREADGROUP để đọc, XACK sau khi ghi kết quả, XPENDING để chẩn đoán, XAUTOCLAIM với ngưỡng nhàn rỗi thận trọng và giới hạn mỗi lần quét. Áp dụng mục 8.3 trước khi chạy.

### 7.2 Job trì hoãn

Sorted Set dùng job ID làm member, thời điểm đến hạn theo epoch mili giây làm score. Scheduler định kỳ kiểm tra trạng thái và hạn hiện tại, thêm bản tin vào Stream, đặt QUEUED và xóa khỏi Sorted Set trong cùng script Lua. MVP có thể dùng một scheduler nhưng hai scheduler chạy đồng thời cũng không được chuyển trùng.

### 7.3 Chống gửi trùng

Khóa tùy chọn được giới hạn theo namespace, ứng dụng, queue và loại tác vụ. Kiểm tra và tạo job nguyên tử. Cùng khóa còn hiệu lực và yêu cầu giống nhau trả ID cũ. Nếu nội dung khác trả HTTP 409. So sánh trường đã chuẩn hóa trước khi thêm thời gian do máy chủ sinh. Cấu hình TTL theo mục 7.6. Hệ thống đích vẫn cần tự xử lý tác động trùng.

### 7.4 Độ bền

Bật AOF trong Compose. Ghi rõ những dữ liệu có thể mất theo cấu hình lưu trữ và triển khai Redis. Riêng Streams không bảo đảm độ bền trước mọi sự cố.

### 7.5 Thao tác nguyên tử

Đặt Lua trong taskflow-redis/src/main/resources/lua/ với tên dưới đây và quản lý phiên bản. Kiểm tra tham số, kiểu khóa, trạng thái, quyền và ID trước khi ghi. Lỗi runtime không tự hoàn tác phần đã ghi. Giới hạn lượng việc mỗi lần gọi và kiểm thử đối chiếu khi lỗi một phần.

| Script | Thao tác trong cùng lần gọi |
|---|---|
| enqueue | Kiểm tra trùng, tạo metadata, XADD, lưu ID và ánh xạ |
| schedule | Kiểm tra trùng, tạo metadata, ZADD, lưu ánh xạ |
| start-execution | Xác minh chủ pending, cấp quyền, tăng phiên bản và lượt, đặt RUNNING |
| complete-job | Kiểm tra quyền, ghi SUCCEEDED, áp dụng thời hạn lưu, XACK |
| retry-job | Kiểm tra quyền, ghi RETRY_WAIT, ZADD hạn mới, XACK |
| dead-letter-job | Xác thực quyền kết thúc lỗi, ghi DLQ nếu bật, chốt trạng thái, XACK |
| promote-job | Kiểm tra trạng thái và hạn, XADD, lưu ID mới và QUEUED, ZREM |
| renew-lease | Kiểm tra quyền còn hiệu lực và gia hạn trong giới hạn thực thi |
| recover-job | Kiểm tra chủ pending và hạn, thay quyền hoặc kết thúc khi hết lượt |

Xóa quyền hiện hành khi rời RUNNING. Nếu bật lịch sử, ghi cùng thao tác. Giữ ID và phiên bản vừa kết thúc để đối chiếu. Gọi lại sau mất phản hồi không được ghi DLQ, đặt lịch lặp hay ACK bản ghi mới hơn. Phân biệt tính nguyên tử và độ bền lưu trữ.

### 7.6 Thời hạn lưu và dung lượng

| Dữ liệu | Mặc định có thể cấu hình |
|---|---|
| SUCCEEDED | 24 giờ sau hoàn tất |
| FAILED, DEAD_LETTER | 7 ngày sau hoàn tất |
| Bản ghi DLQ và payload phát lại | 7 ngày độc lập với dữ liệu nguồn |
| Ánh xạ chống trùng | Suốt thời gian hoạt động và thêm 24 giờ |
| Worker | 60 giây từ heartbeat cuối |
| Lịch sử | 20 lượt gần nhất, hết hạn cùng metadata |
| QUEUED, RUNNING, SCHEDULED, RETRY_WAIT | Không tự hết hạn |

Giữ metadata ít nhất đến khi ánh xạ hết hạn. Bảo vệ bản sao hoặc duy trì tham chiếu payload suốt thời gian phát lại. Với một nhóm, chỉ XDEL sau khi XACK xác nhận thành công trong script. Không cắt Stream theo tuổi hoặc độ dài làm mất bản tin chưa đọc hoặc pending. Dọn DLQ theo lô giới hạn. Xem lại chính sách khi thêm nhóm.

Dùng Redis riêng, đặt giới hạn bộ nhớ và noeviction. Theo dõi bộ nhớ, lượt ghi bị từ chối, tuổi job lâu nhất và độ trễ dọn dẹp. Giảm nhận việc trước khi đầy, báo lỗi tạm thời khi ghi bị từ chối, giữ bản ghi pending, đối chiếu yêu cầu chưa rõ kết quả bằng khóa. Cảnh báo job hoạt động bị mất liên kết. Tinh chỉnh theo số đo.

## 8. Thực thi và đồng thời

### 8.1 Trách nhiệm worker

Kết nối Redis, tạo nhóm nếu chưa tồn tại, đọc bản tin, kiểm tra và giải mã dữ liệu, tìm handler, cấp quyền, chạy trong giới hạn, ghi kết quả trước ACK, xuất log và chỉ số. Xử lý riêng phản hồi nhóm đã tồn tại.

### 8.2 Mô hình đồng thời

Dùng ExecutorService có giới hạn cho CPU hoặc tác vụ chặn thông thường. Đo virtual threads cho công việc I/O và giới hạn tài nguyên khan hiếm. Tách polling, xử lý, phục hồi và kết nối đọc chặn để không cản gia hạn. Giữ chỗ trước khi đọc hoặc thu hồi, giới hạn số bản tin theo chỗ trống, trả chỗ thừa và dừng đọc khi đầy. Không dùng hàng đợi vô hạn. Chiến lược chạy phải cấu hình và kiểm thử được.

### 8.3 Job chạy lâu

Heartbeat báo sức khỏe tiến trình. Lease là quyền thực thi có thời hạn. Thời gian nhàn rỗi của pending dùng để tìm ứng viên thu hồi. Cập nhật Hash heartbeat không đặt lại thời gian này.

1. Mỗi lần khởi động dùng worker ID mới và thời gian Redis. Tăng executionVersion mỗi lần cấp quyền. Lưu jobId, workerId, executionVersion và streamEntryId trong lease bất biến.
2. Gia hạn, hoàn tất, thử lại và báo lỗi đều cần RUNNING, đúng các định danh và quyền chưa hết hạn. Từ chối chủ cũ mà không ghi hay ACK.
3. Gia hạn định kỳ qua executor riêng. Trong cùng script kiểm tra entry vẫn pending, dùng XCLAIM JUSTID để làm mới thời gian nhàn rỗi cho đúng chủ. Mất quyền thì ngừng gia hạn và yêu cầu handler dừng.
4. XAUTOCLAIM chỉ chuyển quyền pending. Script phục hồi kiểm tra người thu hồi vẫn sở hữu entry. Lease còn hiệu lực thì trả pending về chủ cũ và không chạy lại. Khi thay quyền hết hạn, tăng recoveryCount và áp dụng mục 6.4. Nếu job còn QUEUED, cấp quyền bình thường. Quét lại việc thu hồi bị ngắt. Đối chiếu metadata thiếu hoặc sai.
5. Handler cũ có thể tiếp tục sau khi tạm dừng. Token chỉ bảo vệ thao tác Redis. Dùng khóa nghiệp vụ ổn định hoặc kiểm soát phiên bản tại đích. Không dùng số lượt thay đổi làm khóa chống trùng.

Đặt timeout hữu hạn theo loại tác vụ. Không gia hạn quá deadline. Quá hạn thì yêu cầu ngắt, dừng gia hạn và để phục hồi kiểm tra số lượt. Java cần handler hợp tác để dừng. Giữ chỗ đến khi handler thực sự thoát và cảnh báo nếu bị kẹt. Khi khởi động từ chối giới hạn không dương, chu kỳ heartbeat từ TTL worker trở lên, gia hạn không đủ sớm hoặc ngưỡng thu hồi ngắn hơn lease.

### 8.4 Dừng an toàn

Ngừng đọc mới, tiếp tục gia hạn cho việc đang chạy trong thời gian chờ. Ghi kết quả trước ACK. Hết thời gian thì yêu cầu ngắt, dừng gia hạn, từ chối kết quả muộn và để việc chưa xong ở pending cho lần phục hồi sau.

## 9. Thử lại, chờ và DLQ

### 9.1 Chính sách thử lại

Cấu hình số lượt tối đa, độ trễ đầu, hệ số nhân, trần thời gian chờ, nhiễu ngẫu nhiên (jitter) và phân loại ngoại lệ.

``` text
delay = min(initialDelay * multiplier^(attempt - 1), maxDelay)
```

Dùng jitter giảm tình trạng thử lại đồng loạt. Tiêm nguồn ngẫu nhiên hoặc tắt jitter khi cần kiểm thử xác định.

### 9.2 Phân loại lỗi

Tách lỗi ứng dụng có thể thử lại, lỗi vĩnh viễn, payload hỏng, loại tác vụ lạ, Redis không khả dụng và worker bị ngắt. Đưa bản tin hỏng vào DLQ kèm nguyên nhân, tránh vòng lặp vô hạn.

### 9.3 Hàng đợi lỗi

Giữ mã job gốc, loại, payload hoặc tham chiếu an toàn, tóm tắt lỗi, số lượt, thời điểm lỗi, queue nguồn và trace ID. Cho quản trị viên kiểm tra qua API hoặc CLI. Trong V1, phát lại tạo job mới với originalJobId, ngân sách mới và khóa chống trùng riêng cho yêu cầu phát lại. Giữ nguyên trạng thái cuối của nguồn.

## 10. API

Spring Boot là adapter. Worker chạy được khi API dừng. Producer đáng tin cậy có thể dùng SDK trực tiếp.

| Phương thức | Đường dẫn | Mục đích |
|---|---|---|
| POST | /api/v1/jobs | Gửi ngay |
| POST | /api/v1/jobs/scheduled | Hẹn giờ |
| GET | /api/v1/jobs/{jobId} | Trạng thái job |
| GET | /api/v1/queues/{queue}/stats | Thống kê |
| GET | /api/v1/workers | Heartbeat và trạng thái |
| GET | /actuator/health | Sức khỏe |
| GET | /actuator/prometheus | Chỉ số |

Trả mã HTTP phù hợp và lỗi có cấu trúc. Kiểm tra tên queue, loại tác vụ, kích thước payload tối đa và giới hạn thử lại. Bảo vệ thông tin đăng nhập Redis.

## 11. Quan sát hệ thống

V1 cho phép người có quyền xem lịch sử giới hạn gồm lượt, phiên bản, worker, mốc thời gian, thời lượng, kết quả kể cả LEASE_EXPIRED và lỗi đã lọc. Tách số việc sẵn sàng, pending, hẹn giờ, chờ thử lại và DLQ. Độ dài Stream không phản ánh riêng số việc sẵn sàng. Tính thời gian chờ từ queuedAt gần nhất.

-   `taskflow_jobs_submitted_total`
-   `taskflow_jobs_started_total`
-   `taskflow_jobs_succeeded_total`
-   `taskflow_jobs_failed_total`
-   `taskflow_jobs_retried_total`
-   `taskflow_jobs_dead_lettered_total`
-   `taskflow_job_execution_duration_seconds`
-   `taskflow_queue_wait_duration_seconds`
-   `taskflow_queue_depth`
-   `taskflow_worker_active`
-   `taskflow_worker_heartbeat_age_seconds`
-   `taskflow_recoveries_total`
-   `taskflow_stale_completions_rejected_total`
-   `taskflow_execution_timeouts_total`

Giới hạn số tổ hợp nhãn Prometheus. Không dùng jobId, ID người dùng hoặc payload làm nhãn. Log có cấu trúc gồm jobId, taskType, queue, workerId, attempt và traceId. Ẩn bí mật và dữ liệu nhạy cảm.

## 12. Chiến lược kiểm thử

### 12.1 Kiểm thử đơn vị

Kiểm tra công thức chờ và biên jitter, chuyển trạng thái, đăng ký và tra cứu handler, chuyển đổi JSON hai chiều, băm và phạm vi khóa chống trùng, kiểm tra queue và request, phân loại lỗi và tính thời điểm đến hạn.

### 12.2 Tích hợp Redis

Dùng Testcontainers chạy Redis thật. Kiểm tra gửi và nhận, tạo nhóm, ACK, pending, XAUTOCLAIM, chuyển job đến hạn, tranh chấp scheduler, gửi chống trùng nguyên tử, đặt lịch thử lại, chuyển DLQ và kết nối lại.

### 12.3 Chủ động gây lỗi

1. Dừng worker sau khi nhận việc, trước ACK.
2. Dừng sau khi tạo kết quả bên ngoài, trước ACK. Minh họa giao lặp và handler lũy đẳng.
3. Khởi động lại Redis khi có tải, đối chiếu kỳ vọng theo cấu hình lưu trữ.
4. Cho handler lỗi liên tiếp.
5. Gửi đồng thời cùng khóa chống trùng.
6. Chạy hai scheduler trên cùng queue trì hoãn.
7. Chạy quá ngưỡng thu hồi mà không bị xử lý lại khi quyền còn hiệu lực.
8. Dừng A tới khi B tiếp quản. Cho A tiếp tục, từ chối gia hạn, thành công, thử lại, DLQ và ACK từ A. Giữ nguyên pending của B.
9. Ép chuyển pending trong khi lease còn hiệu lực. Khôi phục chủ, xác nhận chỉ một lượt được cấp.
10. Làm mất phản hồi sau khi Redis ghi, gọi lại và xác nhận chỉ một kết quả, không đặt lịch lặp.
11. Dừng trước và sau cấp quyền, để hết lượt cuối, kiểm tra cách đếm và handler bỏ qua ngắt.
12. Thử áp lực bộ nhớ, sai kiểu khóa, hết hạn, dọn dữ liệu, lịch xa, trùng khóa khác nội dung và entry trước khi tạo nhóm. Không báo thành công khi ghi bị từ chối.
13. Làm đầy executor và kiểm tra giới hạn đầu vào cùng khả năng gia hạn đúng lúc.

### 12.4 Chất lượng

Kiểm thử phải tái lập được. Ưu tiên chờ điều kiện hoặc điểm đồng bộ thay cho ngủ tùy ý. Timeout ngắn chỉ dùng trong cấu hình test. Không tắt test để build qua. Tách kiểm thử tích hợp khỏi kiểm thử đơn vị nhanh.

### 12.5 Tiện ích tùy chọn kiểm chứng phục hồi cho từng handler

Dùng JUnit, Redis thật, hai worker và nơi lưu báo cáo cục bộ. Tạo điểm đồng bộ riêng cho test ở Phase 5. Cung cấp bộ kiểm thử và ví dụ ở Phase 7. Đầu vào gồm hàm tạo handler, dữ liệu giả lập, khóa nghiệp vụ ổn định và cách đếm kết quả đã ghi thành công tại đích. Cô lập mỗi lượt chạy. Tuyệt đối không bật cơ chế gây lỗi trên endpoint production.

1. Tạm dừng A ngay sau khi ghi kết quả nhưng trước khi hoàn tất job. Dừng gia hạn, chờ hết quyền rồi để B nhận lượt kế tiếp. Cho A tiếp tục khi B còn giữ pending. Từ chối kết quả của A rồi để B hoàn tất.
2. Chạy đối chứng với nơi lưu chỉ thêm mới. Bộ kiểm tra phải phát hiện hai báo cáo. Chạy lại với nơi lưu bảo đảm khóa nghiệp vụ duy nhất bằng thao tác nguyên tử. Kỳ vọng hai lần gọi handler, một kết quả bên ngoài, một lần từ chối chủ cũ, một trạng thái thành công cuối và không còn pending.
3. Xuất JSON đã lọc và diễn biến theo thời gian bằng Markdown gồm seed, cấu hình, phiên bản JDK/Redis, lần cấp và chuyển quyền, số kết quả, ACK, thời gian phục hồi và điều kiện bị vi phạm. CI phải thất bại khi sai số lượng, thiếu quan sát hoặc quá hạn. Kiểm tra đối chứng riêng. Hướng dẫn chạy từ bản clone sạch bằng một lệnh Maven.

Chỉ kết luận cho nơi lưu được đo. Lặp lại với cùng đầu vào và điểm đồng bộ, không giả định thời gian giống hệt hoặc kết quả đúng một lần ở mọi hệ thống.

## 13. Đo hiệu năng

Chỉ đo sau khi xác minh tính đúng đắn và phục hồi.

### 13.1 Tải mẫu

Dùng tác vụ rỗng để đo chi phí framework, chờ cục bộ có kiểm soát để mô phỏng I/O và phép tính xác định để đo tải CPU.

### 13.2 Biến số

Thay đổi số tiến trình worker (1, 2, 4, 8), độ đồng thời mỗi worker, kích thước lô đọc, kích thước payload, thời lượng, tỷ lệ thử lại và tốc độ gửi.

### 13.3 Chỉ số

Báo cáo job/giây, độ trễ đầu cuối p50/p95/p99, chờ queue, thời gian chạy, CPU và bộ nhớ của ứng dụng và Redis, số lỗi và lần thử lại, thời gian phục hồi sau khi worker dừng. Ghi cấu hình máy, JDK, Redis, Docker và tải. Đo lặp lại. Không trình bày số ước lượng như kết quả thực đo.

### 13.4 Tính công bằng

So một worker với nhiều worker và so platform threads có giới hạn với virtual threads trên cùng tải I/O. Xác định nút thắt trước khi tối ưu. Lưu script và dữ liệu thô trong repo.

## 14. Bảo mật và vận hành

- Giới hạn giao diện mạng cho endpoint quản trị. Không công khai Redis hoặc endpoint quản trị mặc định.
- Đọc bí mật qua biến môi trường. Cung cấp .env.example và không commit .env thật.
- Kiểm tra kích thước payload và loại tác vụ, cấm chạy mã tùy ý từ payload và tránh log toàn bộ dữ liệu.
- Đặt timeout kết nối và đọc, giới hạn thời gian chờ kết nối lại. Đóng client và executor khi dừng. Ghi rõ Redis là hạ tầng tin cậy.

## 15. Lộ trình và tiêu chí nghiệm thu

Thực hiện tuần tự. Mỗi giai đoạn chạy kiểm thử đơn vị, tích hợp và sự cố liên quan, cập nhật tài liệu và sửa lỗi trước khi tiếp tục. P0 ưu tiên tính nguyên tử, quyền chạy, chống ghi từ chủ cũ, lưu trữ, timeout và điều tiết tải. P1 gồm kiểm tra cấu hình trong MVP và công cụ vận hành V1.

### Phase 0 — Kiến trúc và khung dự án

Kiểm tra môi trường, module, Java 21, Maven, cố định phiên bản, thiết lập kiểm tra chất lượng nhẹ, README, cấu hình mẫu và Redis Compose với AOF, volume, health check. Cố định phiên bản image cho test.

Viết chín ADR trong Docs/decisions/ ghi bối cảnh, phương án, lựa chọn, lý do và đánh đổi.

1. ADR-001-redis-streams.md
2. ADR-002-at-least-once-delivery.md
3. ADR-003-job-lifecycle.md
4. ADR-004-atomic-state-transitions.md
5. ADR-005-worker-lease-and-recovery.md
6. ADR-006-idempotency.md
7. ADR-007-data-retention.md
8. ADR-008-concurrency-model.md
9. ADR-009-module-dependencies.md

Nghiệm thu khi mvn clean verify thành công, Redis khởi động được, module không phụ thuộc vòng và core độc lập Spring.

### Phase 1 — Job chạy ngay

Triển khai handler định kiểu, registry, mô hình, kiểm tra cấu hình, Redis, lưu trạng thái và API gửi/tra cứu. Bắt đầu với một chỗ chạy, ghi kết quả trước ACK. Kiểm tra worker riêng chuyển QUEUED → RUNNING → SUCCEEDED trên Redis thật, từ chối đăng ký trùng và cấu hình sai, nhận job gửi trước khi có worker.

### Phase 2 — Nguyên tử và chống trùng

Dùng chung đường gửi SDK/API, kiểm soát bắt đầu và hoàn tất, phiên bản quyền, số lượt và đối chiếu ghi. Bổ sung script theo tính năng. Kiểm tra 100 yêu cầu đồng thời giống nhau cùng khóa chỉ tạo một job và trả cùng ID. Thử xung đột, mất phản hồi, phiên bản cũ và pending sau khi xong.

### Phase 3 — Lập lịch, thử lại và DLQ

Gửi hẹn giờ nguyên tử, chuyển khi đến hạn, chờ tăng dần với jitter giới hạn, phân loại lỗi, cách ly bản tin hỏng và xem DLQ. Hai scheduler chỉ chuyển một lần mỗi chu kỳ và không chạy sớm. Kiểm tra thứ tự, hết lượt, trạng thái cuối, metadata và pending.

### Phase 4 — Đồng thời và giới hạn tải

Tách polling, giữ chỗ, giới hạn điều phối và thời gian, yêu cầu dừng hợp tác, chờ việc đang chạy. Chỉ bật virtual threads theo lựa chọn trong khi chờ số đo. Khi quá tải phải giới hạn đọc, không trả chỗ sớm, không ACK việc dở và ghi chính sách khi đầy.

### Phase 5 — Quyền chạy và phục hồi

Triển khai định danh worker, heartbeat, gia hạn, thu hồi pending, thay quyền hết hạn, dừng an toàn và điểm đồng bộ mục 12.5. Kiểm chứng sự cố trước và sau tác động bên ngoài, job dài, chủ cũ, giới hạn lượt sau nhiều sự cố và handler lũy đẳng.

### Phase 6 — Quan sát và lưu trữ

Thực hiện mục 7.6, log có cấu trúc, mã liên kết, thống kê worker/queue, sức khỏe, Prometheus, CLI chạy worker/scheduler và kiểm tra job/DLQ. Kiểm tra thu thập riêng từng vai trò, giới hạn nhãn, lọc dữ liệu và dọn dưới tải mà vẫn giữ việc pending và tham chiếu phát lại.

### Phase 7 — Độ tin cậy và hiệu năng

Chạy ma trận lỗi, gián đoạn Redis. Nghiệm thu riêng tiện ích mục 12.5 bằng cả ca phát hiện trùng và ca lũy đẳng. Phân tích CPU, heap, luồng và so sánh hai kiểu luồng có giới hạn theo mục 13. Lưu script tái lập, kết quả thô, môi trường, giới hạn và nút thắt. Báo cáo thông lượng, p50/p95/p99, CPU, RAM với 1, 2, 4, 8 worker. Không tự điền số thiếu.

### Phase 8 — SDK, tài liệu và demo

Hoàn thiện SDK và Compose cho mọi vai trò. Viết hướng dẫn nhanh, ví dụ tạo báo cáo và sơ đồ tuần tự cho thành công, thử lại, worker chết. Lưu số liệu trong Docs/benchmarks/ và kịch bản trong Docs/failure-scenarios/. Từ bản clone sạch cần chạy được năm minh họa.

1. Gửi 1.000 job cho ba worker, dừng một worker giữa chừng, phục hồi, đối chiếu từng ID và báo số lượt trùng.
2. Tắt jitter, cho bốn lượt thất bại, chờ lần lượt 1, 2, 4 giây và xem DLQ.
3. Kiểm tra 100 yêu cầu cùng khóa qua API công khai.
4. Trình bày khả năng mở rộng theo worker.
5. So sánh platform threads và virtual threads trên cùng tải CPU và I/O.

### Ranh giới phiên bản

Phase 0–6 hoàn thiện MVP chức năng. Phase 7–8 cung cấp minh chứng và trải nghiệm cho mục 16. V1 đầy đủ bổ sung lịch sử giới hạn, phát lại DLQ và tạm dừng/tiếp tục queue. Khi tạm dừng không cấp lượt mới, vẫn gia hạn lượt đang chạy và giữ job đã nhận. Kiểm tra chống phát lại trùng và tiếp tục chạy.

V1.1 dự kiến giới hạn tốc độ, hủy và ưu tiên. Thử ba Stream cao, thường, thấp với trọng số 6:3:1 và kiểm tra nguy cơ bỏ đói trước khi mở API. V1.2 xem xét cron và OpenTelemetry. Dashboard tùy chọn sau đó. Các phần mở rộng nằm ngoài tiêu chí bản portfolio.

## 16. Điều kiện hoàn thành

- [x] Java 21 và Maven build sạch, core không phụ thuộc Spring Boot.
- [x] Gửi ngay, worker riêng chạy handler đã đăng ký, tra cứu trạng thái.
- [x] Dùng đúng consumer group, thử lại có backoff, DLQ và đặt lịch.
- [x] Thu hồi pending, gửi chống trùng nguyên tử và dừng an toàn.
- [x] Kiểm thử tích hợp và gây lỗi đều đạt.
- [x] Có chỉ số, log cấu trúc và demo Compose từ bản clone sạch.
- [x] Số đo tái lập được, có tài liệu kiến trúc, ngữ nghĩa giao việc và giới hạn.
- [x] Worker hết quyền không sửa kết quả hoặc ACK việc mới.
- [x] Đạt kiểm thử timeout, quá tải, thời hạn lưu và áp lực bộ nhớ.
- [x] SDK trực tiếp và HTTP dùng chung quy tắc kiểm tra và chống trùng.
- [x] Luồng gửi, xử lý, phục hồi và tra cứu chạy được khi không cài tiện ích mục 12.5.
- [x] Có đủ chín ADR và năm kịch bản demo.

### Ghi chú sau triển khai

Xem [hướng dẫn vận hành](../README.md), [biên bản từng giai đoạn](implementation.md), [kịch bản lỗi](failure-scenarios/README.md) và [số liệu đo](benchmarks/README.md). Các sơ đồ và API ban đầu thể hiện mục tiêu thiết kế. Mã dùng Jobs.Request, TaskRegistry.register và TaskFlowClient. Handler kết thúc bình thường để báo thành công hoặc ném ngoại lệ khi lỗi. SDK và API dùng chung RedisStore. Các thao tác Redis dùng chung một script Lua để kiểm tra điều kiện và cập nhật nhất quán. Có thể ghi đè timeout mặc định theo loại tác vụ bằng TASKFLOW_TIMEOUTS. Kiểm thử phục hồi là tiện ích tùy chọn. Mục 19 bổ sung Redis Cluster, JWT và chuyển vùng có kiểm soát. Việc xác minh hiện giới hạn ở môi trường thử nghiệm cục bộ.

## 17. Quy tắc cho tác nhân lập trình

1. Kiểm tra trước khi sửa, tránh ghi đè mù quáng.
2. Tóm tắt hiện trạng, thay đổi nhỏ tiếp theo và rủi ro.
3. Triển khai từng giai đoạn hoặc lát cắt chức năng.
4. Biên dịch và kiểm thử sau mỗi thay đổi đáng kể.
5. Không dùng hàm giả báo thành công.
6. Phân loại, ghi log an toàn và báo lỗi rõ ràng.
7. Không tuyên bố giao đúng một lần.
8. Lưu kết quả hoặc lịch thử lại trước ACK.
9. Giới hạn hàng đợi worker.
10. Không tự thêm Kafka, Kubernetes, dashboard hay công nghệ ngoài phạm vi.
11. Đo trước khi tối ưu.
12. Không bịa số liệu.
13. Giữ API nhỏ, định kiểu rõ ràng.
14. Kiểm thử đồng thời và lỗi bên cạnh trường hợp thành công.
15. Ghi quyết định quan trọng bằng ADR ngắn trong Docs/decisions/.
16. Cập nhật đặc tả khi đổi thiết kế và giải thích lý do.
17. Không commit bí mật, thông tin đăng nhập, cấu hình cục bộ hoặc dữ liệu người dùng thật.

### Báo cáo sau mỗi giai đoạn

Nêu phần đã làm, file và module chính, lệnh thực chạy, kết quả build/test quan sát được, rủi ro hoặc giới hạn còn lại và giai đoạn đề xuất tiếp theo. Không báo đạt nếu chưa chạy và xem kết quả.

## 18. Chỉ dẫn khởi tạo ban đầu (đã hoàn thành)

Chỉ bắt đầu Phase 0 khi được yêu cầu triển khai.

1. Kiểm tra repo và môi trường Java/Maven.
2. Báo cấu trúc và ràng buộc hiện có.
3. Đề xuất module Maven và sơ đồ phụ thuộc.
4. Tạo khung, cấu hình build, ADR và Redis Compose cơ sở.
5. Kiểm tra Redis khởi động và chạy mvn clean verify.
6. Báo kết quả chính xác rồi dừng. Chờ xác minh khung trước khi triển khai engine hàng đợi.

Mục tiêu dài hạn là framework phân tán đáng tin cậy, đo lường được và tái sử dụng được.

## 19. Mở rộng để tái sử dụng trong môi trường thật

Phần này thay thế các giới hạn tương ứng của bản đầu ở mục 1.2 và 15. Giữ tương thích với job cũ và Redis đơn. Hệ thống vẫn giao việc ít nhất một lần. Không cam kết xử lý đúng một lần ở dịch vụ bên ngoài.

| Hạng mục | Điều kiện nghiệm thu |
|---|---|
| Phân quyền | Mặc định xác thực JWT, kiểm tra chữ ký, nhà phát hành, đối tượng nhận, hạn và quyền. Chỉ mở chế độ demo bằng cấu hình rõ ràng. Kiểm tra 401, 403 và 2xx. |
| Redis Cluster | Lettuce định tuyến theo hash slot. Mỗi namespace nằm trong một slot, khai báo khóa cho Lua. Thử trên cụm ba primary, kiểm tra chống trùng, retry, ACK và lịch sử. |
| Nhiều vùng | Một vùng ghi tại một thời điểm. Chuyển quyền có điều kiện bằng phiên bản tăng dần, từ chối vùng cũ kể cả khi hoàn tất muộn. Diễn tập chuyển và trả quyền. Không tự động chuyển khi mất kết nối. |
| Timeout và tác động bên ngoài | Ghi nhận timeout theo loại tác vụ khi cấp quyền. Duy trì khóa nghiệp vụ qua retry và phát lại. Kiểm tra ghi nguyên tử ở đích. |
| Ưu tiên | Ba mức HIGH, NORMAL, LOW. Khi cả ba luôn có việc, chia lượt 6:3:1 và giữ thứ tự trong từng mức. Job cũ mặc định NORMAL. |
| Giới hạn tốc độ | Áp dụng chung cho nhiều worker theo queue trong Redis. Quá giới hạn không mất lượt. |
| Cron | Biểu thức sáu trường, múi giờ rõ ràng, khóa duy nhất theo lịch và thời điểm. Hai scheduler không được tạo trùng. |
| Vận hành | Hướng dẫn dùng lại SDK, kiểm tra quyền, chuyển vùng, sao lưu, khôi phục, giới hạn và kiểm thử từ bản sạch. |

Cần kiểm chứng riêng trên hạ tầng đích trước khi triển khai. Xem [hướng dẫn vận hành](production.md).

**Triển khai và giới hạn đã xác minh**

- API mặc định cần khóa công khai RSA dạng PEM, issuer và audience. Ba scope gồm jobs.write, jobs.read và ops.read. Chế độ demo tắt xác thực và chỉ dành cho môi trường cục bộ.
- TASKFLOW_REDIS_MODE=cluster dùng một slot cho mỗi namespace. Dữ liệu từ Redis đơn không tự chuyển sang namespace có hash tag. Chuyển vùng cần đồng bộ replica, khóa nguồn ghi cũ và xác nhận phiên bản trước khi nâng quyền.
- TASKFLOW_CRON_FILE trỏ tới tệp JSON khai báo biểu thức sáu trường và múi giờ. Sau gián đoạn, chỉ bù lần gần nhất trong 60 giây. Giới hạn tốc độ tính cả việc thu hồi trên cửa sổ trượt một giây.
- context.effectKey() ổn định qua retry và replay. JdbcEffects.once ghi biên nhận cùng giao dịch với thay đổi cơ sở dữ liệu. Tác động HTTP vẫn cần hệ thống đích phối hợp.
- [Ví dụ ứng dụng Maven độc lập](../samples/consumer/pom.xml) và [kết quả đo](benchmarks/extension.csv) đi kèm. Xác minh chính sách mạng, TLS, phân quyền Redis, dự phòng và khôi phục từ bản sao lưu ở hạ tầng thật trước khi phát hành.

## 20. Kiểm soát tải và giám sát

- Worker dành bộ hẹn giờ riêng cho timeout, gia hạn lease và heartbeat. Khi tắt, dừng nhận việc rồi chờ các job đang chạy trong thời gian cấu hình. Handler cần xử lý tín hiệu ngắt.
- Worker tự điều chỉnh mặc định cho cả platform thread và virtual thread. Mỗi worker bắt đầu ở mức trần `TASKFLOW_CONCURRENCY` (4), có thể giảm tới `TASKFLOW_MIN_CONCURRENCY` (1). Đặt `TASKFLOW_ADAPTIVE=false` để giữ mức cố định. Cả job mới lẫn job thu hồi đều phải giữ chỗ trước khi đọc.
- Mỗi giây, một luồng độc lập kiểm tra tải CPU của tiến trình, số job chạy đồng thời cao nhất, timeout, độ trễ Redis và tín hiệu `Jobs.DownstreamOverloaded` từ handler. Khi quá tải, worker giảm một nửa số chỗ, giữ các job đang chạy rồi tăng dần sau hai khoảng đo ổn định nếu có nhu cầu. Tín hiệu quá tải từ handler dùng chính sách retry và DLQ hiện có. Xem [quy tắc chi tiết](decisions/ADR-008-concurrency-model.md).
- API worker, SSE và STOMP cung cấp mức sàn, giới hạn hiện tại, mức trần và lý do thay đổi gần nhất qua heartbeat. Dashboard hiển thị giới hạn hiện tại và mức trần. Trong lúc giảm tải, số job đang chạy có thể tạm thời cao hơn giới hạn mới.
- Mọi producer cùng hàng đợi phải đặt cùng `TASKFLOW_MAX_OUTSTANDING` (mặc định 0). Redis kiểm tra trùng trước khi đếm job sẵn sàng, đang chờ xác nhận và đang hẹn giờ hoặc thử lại. Khi đầy, API trả 429 và SDK báo `Jobs.QueueFull`.
- Dashboard tại `/ops/index.html` dùng SSE để xem số liệu hàng đợi và worker với `ops.read`. Theo dõi riêng job cần `jobs.read`. STOMP tại `/ws/ops` yêu cầu `ops.read` khi nâng cấp HTTP, hỗ trợ đăng ký và yêu cầu cập nhật riêng cho phiên hiện tại. Các kênh này có thể bỏ qua trạng thái trung gian. Redis giữ trạng thái chính thức.
- Khi ứng dụng cài OpenTelemetry SDK hoặc Java agent, nối span gửi việc với các lần thực thi bằng W3C traceparent. Không đưa payload, token hay baggage vào thuộc tính span của TaskFlow.
- [Bài thử tải nhiều producer](benchmarks/README.md) kiểm tra số job duy nhất, trạng thái kết thúc, số lượt thử, p95 và p99. Chạy lại trên hạ tầng đích trước khi chọn giới hạn. Xem [sơ đồ](diagrams/TaskFlow.vi.pdf).

## 21. Kiểm tra trước khi phát hành

Chạy ứng dụng mẫu đã đóng gói độc lập với ba image Docker. Kiểm tra quyền JWT, nội dung CSV, khôi phục hàng đợi sau khi Redis khởi động lại, khóa chống trùng và dữ liệu trong bản sao RDB. Khi Redis dừng, API đang chạy phải trả 200 cho liveness, 503 cho readiness, health tổng hợp và yêu cầu tạo job hợp lệ đã xác thực. Xem [đánh giá triển khai](production-readiness.vi.md).

Dừng worker, gửi một job trước và một job sau thời điểm sao lưu. Khi Redis khởi động lại có kiểm soát với AOF, cả hai job phải còn trong hàng đợi và hoàn tất khi worker chạy lại. Khi chỉ nạp bản sao RDB vào Redis thứ hai, phải tìm thấy job đầu cùng khóa chống trùng và xác nhận job gửi sau thời điểm sao lưu không có trong dữ liệu khôi phục.

## 22. Phát hành 0.1.0

- Kiểm tra gói Maven đã cố định phiên bản với ứng dụng Java 21 độc lập, danh mục thành phần CycloneDX và mã kiểm tra SHA-256. Tách phụ thuộc kiểm thử khỏi các module chạy thật. Xem [hướng dẫn phát hành](release.md).
- Kiểm tra HTTPS, Redis TLS có xác minh tên máy, ACL theo dịch vụ và thông tin xác thực đọc từ file. Giữ tên ba Sentinel và địa chỉ máy Redis gặp sự cố phân giải được trong lúc chuyển đổi. Sau khi xác nhận replica nhận dữ liệu, dừng đột ngột máy chính và kiểm tra các dịch vụ tự kết nối lại, phục hồi job, chống gửi trùng và xử lý job hẹn giờ mới.
- Dùng hai worker xử lý giữ hàng trên PostgreSQL. Đối chiếu biên nhận, tồn kho, đơn hàng và trạng thái cuối khi có yêu cầu trùng đồng thời, giao dịch bị hủy hoặc mất xác nhận. Ứng dụng tích hợp chịu trách nhiệm về khóa nghiệp vụ, giao dịch và các mục tiêu vận hành.
