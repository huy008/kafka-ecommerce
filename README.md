# 🛒 Hệ Thống E-Commerce Event-Driven Microservices Với Apache Kafka (v2.0)

Chào mừng bạn đến với dự án **Hệ Thống Thương Mại Điện Tử Phân Tán (Event-Driven Microservices Architecture)** chuẩn doanh nghiệp, được xây dựng theo mô hình **Maven Multi-Module**, **Choreography-based Saga Pattern**, **Transactional Outbox**, **Idempotent Consumer**, **Kafka Streams Real-time Analytics**, và **API Gateway**.

---

## 🏛️ 1. Sơ Đồ Kiến Trúc Microservices (Architecture Diagram)

```mermaid
flowchart TD
    Client["Client / Web UI / Mobile App"] --> Gateway["API Gateway (Port 8080)\n- Single Entry Point\n- Reverse Proxy & Routing\n- Mission Control Dashboard"]

    subgraph ServiceMesh ["Cụm Dịch Vụ Microservices Độc Lập"]
        Gateway -->|/api/orders| OrderSvc["1. Order Service (8081)\nDB: orderdb\n- Transactional Outbox Pattern\n- Saga Coordinator"]
        Gateway -->|/api/inventory| InvSvc["2. Inventory Service (8082)\nDB: inventorydb\n- Quản lý tồn kho thực tế\n- Khóa & Xả hàng tồn kho"]
        Gateway -->|/api/payments| PaySvc["3. Payment Service (8083)\nDB: paymentdb\n- Idempotent Payment Gateway\n- Kích hoạt lệnh bù trừ Saga"]
        Gateway -->|/api/fraud| FraudSvc["4. Fraud Detection Service (8084)\n- Kafka Streams Engine\n- Sliding Window 30s Realtime"]
        Gateway -->|/api/notifications| NotifSvc["5. Notification Service (8085)\n- Mô phỏng Email / SMS / Push Notif"]
        Gateway -->|/api/vouchers| VoucherSvc["6. Voucher Service (8086)\nDB: voucherdb\n- Quản lý mã giảm giá\n- Saga Compensation hoàn voucher"]
    end

    subgraph KafkaCluster ["Apache Kafka Cluster (KRaft Broker 9092)"]
        TopicOrderCreated["order-created-events"]
        TopicInvReserved["inventory-reserved-events"]
        TopicInvFailed["inventory-failed-events"]
        TopicPaySuccess["payment-success-events"]
        TopicPayFailed["payment-failed-events"]
        TopicCompensate["inventory-release-events (Lệnh Bù Trừ)"]
        TopicFraudAlert["fraud-alerts"]
    end

    OrderSvc -->|"1. Outbox Event"| TopicOrderCreated
    TopicOrderCreated --> InvSvc
    TopicOrderCreated --> FraudSvc

    InvSvc -->|"2a. Kho đủ hàng"| TopicInvReserved
    InvSvc -->|"2b. Kho hết hàng"| TopicInvFailed

    TopicInvReserved --> PaySvc
    PaySvc -->|"3a. Thanh toán OK"| TopicPaySuccess
    PaySvc -->|"3b. Thẻ lỗi/Hết tiền"| TopicPayFailed
    PaySvc -->|"3c. Lệnh Bù Trừ (Xả kho)"| TopicCompensate
    TopicCompensate --> InvSvc

    TopicPaySuccess --> OrderSvc
    TopicPaySuccess --> NotifSvc
    TopicInvFailed --> OrderSvc
    TopicPayFailed --> OrderSvc

    FraudSvc -->|"Cảnh báo gian lận"| TopicFraudAlert
    TopicFraudAlert --> OrderSvc
    TopicFraudAlert --> NotifSvc
```

---

## 💎 2. Các Kỹ Thuật Đỉnh Cao Trong Phiên Bản Microservices v2.0

| Kỹ thuật / Pattern | Vấn đề trong thực tế | Giải pháp thực tế trong project v2.0 |
| :--- | :--- | :--- |
| **Database-per-Service** | Chia sẻ database gây phụ thuộc chặt chẽ, không thể scale độc lập. | Mỗi Microservice sở hữu Database riêng biệt (`orderdb`, `inventorydb`, `paymentdb`). Không service nào được truy cập DB của service khác. |
| **Choreography Saga Pattern** | Giao dịch phân tán giữa nhiều service không thể dùng `@Transactional` ACID truyền thống. | Phối hợp qua chuỗi sự kiện Kafka: Order $\rightarrow$ Inventory $\rightarrow$ Payment $\rightarrow$ Notification. |
| **Saga Compensation (Bù Trừ)** | Khi thanh toán thất bại, số lượng hàng đã giữ trong kho sẽ bị treo vĩnh viễn. | `PaymentService` tự động phát sinh lệnh `InventoryReleaseCommand` sang topic `inventory-release-events` để kho tự động hoàn trả số lượng. |
| **Transactional Outbox Pattern** | Đặt hàng thành công nhưng broker Kafka mất mạng $\rightarrow$ Mất dữ liệu (*Dual-Write*). | `OrderService` lưu Order và Outbox Event vào **cùng 1 SQL Transaction**. Outbox Publisher quét và đẩy Kafka với xác nhận ACK đồng bộ (`.get(5s)`). |
| **Idempotent Consumer** | Kafka retry khi mất kết nối mạng có thể gây trừ tiền hoặc trừ kho 2 lần. | Bảng `processed_events` trong mỗi service lưu `eventId`. Nếu nhận lại bản tin cũ, Consumer lập tức bỏ qua. |
| **Kafka Streams (Windowing)** | Phân tích gian lận thời gian thực với khối lượng dữ liệu dòng chảy lớn. | `FraudDetectionService` chạy độc lập với Kafka Streams Sliding Window 30s gom nhóm theo `customerId`. Phát hiện $\ge 3$ đơn/30s hoặc tổng tiền $\ge 50$ triệu. |
| **API Gateway & Mission Control UI** | Client phải nhớ quá nhiều port của từng service. | `api-gateway` (Port 8080) là Single Entry Point, định tuyến traffic và phục vụ giao diện Web Dashboard quản trị trực quan. |

---

## 📁 3. Cấu Trúc Dự Án (Maven Multi-Module)

```
kafka-ecommerce-eventdriven/
├── pom.xml                               # Root POM quản lý BOM, version và modules
├── docker-compose.yml                    # Cụm Apache Kafka KRaft + Kafka UI
├── README.md                             # Tài liệu hướng dẫn toàn diện
├── common-contracts/                     # Module chia sẻ Event DTOs & Constants
│   ├── pom.xml
│   └── src/main/java/com/ecommerce/common/
│       ├── constant/KafkaTopicConstants.java
│       └── event/                        # OrderCreatedEvent, InventoryReservedEvent, PaymentSuccessEvent, ...
├── order-service/                        # Service quản lý đơn hàng & Transactional Outbox (Port 8081)
│   ├── pom.xml
│   └── src/main/java/com/ecommerce/order/
├── inventory-service/                    # Service quản lý kho & Saga Compensation (Port 8082)
│   ├── pom.xml
│   └── src/main/java/com/ecommerce/inventory/
├── payment-service/                      # Service thanh toán & Idempotency Guard (Port 8083)
│   ├── pom.xml
│   └── src/main/java/com/ecommerce/payment/
├── fraud-detection-service/              # Kafka Streams Engine độc lập phân tích gian lận (Port 8084)
│   ├── pom.xml
│   └── src/main/java/com/ecommerce/fraud/
├── notification-service/                 # Service gửi thông báo Email/SMS khách hàng (Port 8085)
│   ├── pom.xml
│   └── src/main/java/com/ecommerce/notification/
├── voucher-service/                      # Service quản lý Voucher & Saga Compensation (Port 8086)
│   ├── pom.xml
│   └── src/main/java/com/ecommerce/voucher/
└── api-gateway/                          # Cổng Gateway & Web Mission Control Dashboard (Port 8080)
    ├── pom.xml
    └── src/main/resources/static/index.html
```

---

## 🚀 4. Hướng Dẫn Khởi Chạy

### Bước 1: Khởi động Apache Kafka Broker & Kafka UI bằng Docker
```powershell
docker compose up -d
```
- **Kafka Broker**: `localhost:9092`
- **Kafka UI**: [http://localhost:8085](http://localhost:8085)

### Bước 2: Build & Chạy Kiểm Thử Tự Động (Maven)
```powershell
.\mvnw.cmd test
```
Toàn bộ các test case kiểm tra Transactional Outbox, Idempotent Consumer, và Saga Compensating Stock Release sẽ được thực thi trên cả cụm modules.

### Bước 3: Khởi Động Các Microservices
Mở từng cửa sổ PowerShell (hoặc chạy trong IDE) và khởi động các service:

```powershell
# 1. Order Service (Port 8081)
.\mvnw.cmd spring-boot:run -pl order-service

# 2. Inventory Service (Port 8082)
.\mvnw.cmd spring-boot:run -pl inventory-service

# 3. Payment Service (Port 8083)
.\mvnw.cmd spring-boot:run -pl payment-service

# 4. Fraud Detection Service (Port 8084)
.\mvnw.cmd spring-boot:run -pl fraud-detection-service

# 5. Notification Service (Port 8085)
.\mvnw.cmd spring-boot:run -pl notification-service

# 6. Voucher Service (Port 8086)
.\mvnw.cmd spring-boot:run -pl voucher-service

# 7. API Gateway & Dashboard (Port 8080)
.\mvnw.cmd spring-boot:run -pl api-gateway
```

---

## 🖥️ 5. Các Cổng Truy Cập Hệ Thống

| Microservice | Port | URL Truy Cập | Mục Đích |
| :--- | :---: | :--- | :--- |
| 🌐 **API Gateway & Web Dashboard** | `8080` | [http://localhost:8080](http://localhost:8080) | **Giao diện Mission Control chính**, điều khiển kịch bản 1-click |
| 🛍️ **Order Service** | `8081` | [http://localhost:8081/swagger-ui.html](http://localhost:8081/swagger-ui.html) | Quản lý Đơn hàng & Transactional Outbox |
| 📦 **Inventory Service** | `8082` | [http://localhost:8082/swagger-ui.html](http://localhost:8082/swagger-ui.html) | Quản lý Tồn kho & Xả kho bù trừ |
| 💳 **Payment Service** | `8083` | [http://localhost:8083/swagger-ui.html](http://localhost:8083/swagger-ui.html) | Quản lý Thanh toán & Giao dịch |
| 🌊 **Fraud Detection Service** | `8084` | [http://localhost:8084/swagger-ui.html](http://localhost:8084/swagger-ui.html) | Kafka Streams Engine phân tích gian lận 30s |
| 📩 **Notification Service** | `8085` | [http://localhost:8085/swagger-ui.html](http://localhost:8085/swagger-ui.html) | Thông báo Email/SMS khách hàng |
| 🏷️ **Voucher Service** | `8086` | [http://localhost:8086/swagger-ui.html](http://localhost:8086/swagger-ui.html) | Quản lý Voucher & Khuyến mãi |
| ⚡ **Debezium Kafka Connect** | `8087` | [http://localhost:8087](http://localhost:8087) | CDC Engine stream WAL log sang Kafka (REST API) |
| 📊 **Kafka UI Cluster** | `8089` | [http://localhost:8089](http://localhost:8089) | Giám sát Topics, Consumer Groups, Partitions, Offsets |
| 🔍 **Zipkin Distributed Tracing** | `9411` | [http://localhost:9411](http://localhost:9411) | Truy vết luồng sự kiện phân tán End-to-End (TraceId / SpanId) |
| 🐘 **Order PostgreSQL DB** | `5432` | `localhost:5432/orderdb` | Database hỗ trợ Logical WAL cho Debezium CDC |

---

## 🔍 6. Chuẩn Enterprise Distributed Tracing (Java 21 / Spring Boot 3.x)

Hệ thống được thiết kế theo tiêu chuẩn công nghiệp hiện đại nhất cho quan sát phân tán (**Distributed Observability**):

1. **Thư viện chuẩn (Micrometer Tracing + OpenTelemetry Bridge)**:
   - Sử dụng `micrometer-tracing-bridge-otel` và `opentelemetry-exporter-zipkin`.
   - Chuẩn định dạng ngữ cảnh W3C TraceContext: `traceparent: 00-{traceId}-{spanId}-{flags}`.
2. **Tự động liên kết qua Kafka (Spring Kafka Observation)**:
   - Kích hoạt `spring.kafka.template.observation-enabled=true` và `spring.kafka.listener.observation-enabled=true`.
   - Khi gửi/nhận message qua Kafka, `traceparent` tự động được đóng gói vào Kafka Record Headers.
3. **Giải pháp Transactional Outbox Context Propagation**:
   - Khi API Gateway gửi `POST /api/orders`, một `traceId` được sinh ra.
   - `OrderService`, `InventoryService`, `PaymentService` đều lưu vết `traceparent` vào bảng Outbox trong cùng SQL transaction với nghiệp vụ (**Zero Dual-Write**).
   - Các `OutboxPublisher` chạy nền nạp `traceparent` gốc vào Kafka Header thông qua `OutboxRelaySupport`, giúp luồng trace xuyên suốt từ HTTP REST đến tận Kafka Consumer và các bước bù trừ Saga!
4. **Độ Tin Cậy Dữ Liệu & Xử Lý Lỗi Kafka (Enterprise Reliability)**:
   - **Dead Letter Queue (DLQ / DLT) & Exponential Backoff**: `KafkaReliabilityAutoConfiguration` tự động cấu hình `DefaultErrorHandler` với 3 lần retry theo cấp số nhân (`500ms -> 1s -> 2s`) cho lỗi tạm thời, và chuyển ngay Poison Pill (JSON hỏng / `IllegalArgumentException`) sang topic `<topic>.DLT`.
   - **Optimistic Locking (`@Version`) & Atomic Idempotency**: Bảo vệ tồn kho, đơn hàng, thanh toán và voucher chống race condition và trùng lặp message.
4. **Tương quan Log (MDC Log Correlation)**:
   - Mọi log console đều chứa pattern chuẩn: `INFO [order-service,traceId,spanId]`.
   - Bạn chỉ cần copy `traceId` từ terminal dán vào Zipkin (`http://localhost:9411`) để xem toàn bộ hành trình sự kiện (waterfall timeline).

---

## 🧪 6. Các Kịch Bản Thử Nghiệm Saga Thực Chiến (1-Click trên Web UI)

Truy cập **[http://localhost:8080](http://localhost:8080)** để bấm trực tiếp các nút thử nghiệm kịch bản:

### 🟢 Kịch bản 1: Happy Path Saga (Đặt hàng thành công trọn vẹn)
- **Hành động**: Đặt đơn hàng MacBook Pro (45.000.000 VND).
- **Luồng sự kiện**:
  1. `order-service`: Lưu đơn (`PENDING`) $\rightarrow$ Outbox Worker đẩy `OrderCreatedEvent`.
  2. `inventory-service`: Nhận event $\rightarrow$ Giữ 1 máy trong kho $\rightarrow$ Phát sinh `InventoryReservedEvent`.
  3. `payment-service`: Nhận event $\rightarrow$ Trừ tiền thành công $\rightarrow$ Phát sinh `PaymentSuccessEvent`.
  4. `order-service`: Nhận `PaymentSuccessEvent` $\rightarrow$ Cập nhật đơn thành `CONFIRMED`.
  5. `notification-service`: Nhận event $\rightarrow$ Gửi Email hóa đơn cho khách.

---

### 🔴 Kịch bản 2: Kho Hết Hàng (Inventory Failure)
- **Hành động**: Đặt đơn hàng sản phẩm `FAIL_INVENTORY_PRODUCT` (Tồn kho = 0).
- **Luồng sự kiện**:
  1. `order-service`: Lưu đơn $\rightarrow$ Phát sinh `OrderCreatedEvent`.
  2. `inventory-service`: Kiểm tra kho thấy số lượng = 0 $\rightarrow$ Bắn `InventoryFailedEvent`.
  3. `order-service`: Cập nhật đơn thành `FAILED_OUT_OF_STOCK`.
  4. Không gọi sang `payment-service` (tiết kiệm chi phí giao dịch).
  5. `notification-service`: Gửi thông báo hết hàng cho khách.

---

### 🟡 Kịch bản 3: Saga Compensating Rollback (Thanh toán lỗi $\rightarrow$ Bù trừ xả kho)
- **Hành động**: Đặt đơn hàng với tài khoản `FAIL_PAYMENT_USER` (Thẻ bị từ chối).
- **Luồng sự kiện**:
  1. `order-service`: Tạo đơn hàng $\rightarrow$ Phát sinh `OrderCreatedEvent`.
  2. `inventory-service`: Đủ hàng $\rightarrow$ Khóa 1 sản phẩm trong kho $\rightarrow$ Bắn `InventoryReservedEvent`.
  3. `payment-service`: Cổng thanh toán từ chối thẻ $\rightarrow$ Ghi nhận thanh toán `FAILED`.
  4. **KÍCH HOẠT LỆNH BÙ TRỪ SAGA**: `payment-service` bắn `InventoryReleaseCommand` sang topic `inventory-release-events`.
  5. `inventory-service`: Nhận lệnh bù trừ $\rightarrow$ **Tự động cộng lại số lượng vào kho khả dụng!**
  6. `order-service`: Cập nhật đơn thành `FAILED_PAYMENT`.

---

### 🟣 Kịch bản 4: Tấn Công Spam / Gian Lận (Kafka Streams Real-time Analytics)
- **Hành động**: User `hacker_99` đặt liên tiếp 4 đơn hàng trong vòng 1 giây.
- **Luồng sự kiện**:
  1. Cả 4 đơn được đẩy lên topic `order-created-events`.
  2. `fraud-detection-service`: Kafka Streams Sliding Window 30s phát hiện $\ge 3$ đơn của cùng 1 user $\rightarrow$ Bắn `FraudAlertEvent` vào topic `fraud-alerts`.
  3. `order-service`: Lắng nghe cảnh báo $\rightarrow$ Tự động chuyển các đơn của user này sang trạng thái `FRAUD_SUSPECTED` để đóng băng tài khoản.

---

## ⚡ 7. Nâng Cấp Chuẩn Enterprise: Debezium CDC (Zero-Polling Transactional Outbox)

Hệ thống hỗ trợ 2 chế độ xử lý Transactional Outbox:

### 1. So Sánh Hai Mô Hình

| Đặc tính | Polling Outbox (`@Scheduled`) | Debezium CDC (PostgreSQL WAL) |
| :--- | :--- | :--- |
| **Cơ chế** | Định kỳ 1s chạy query `SELECT ... FROM outbox_events WHERE status = 'PENDING'` | Đọc trực tiếp **Write-Ahead Log (WAL)** của PostgreSQL |
| **Độ trễ (Latency)** | 1.000 ms (1 giây) | **10 – 20 mili-giây (Sub-second)** |
| **Tải Database** | Gây tải liên tục câu query `SELECT` kể cả khi không có đơn hàng mới | **Zero-query load** (chỉ đọc file WAL từ đĩa, không can thiệp engine SQL) |
| **Mở rộng (Scaling)** | Dễ tranh chấp lock hàng khi chạy nhiều instance `order-service` | Single connector stream tuần tự, hoàn toàn không khóa bảng |
| **Phù hợp** | Môi trường Dev Local nhanh (In-memory H2) | **Môi trường Production chịu tải hàng triệu đơn** |

### 2. Cách Kích Hoạt Chế Độ Debezium CDC

1. **Khởi động Docker containers**:
   ```powershell
   docker compose up -d
   ```
   Lệnh này sẽ khởi động Kafka Broker (9092), Kafka UI (8089), Zipkin (9411), PostgreSQL (5432) và Debezium Connect (8087).

2. **Đăng ký Debezium Outbox Connector**:
   ```powershell
   .\debezium\register-connector.ps1
   ```
   Script sẽ tự động đăng ký `order-outbox-connector` vào Kafka Connect REST API với Single Message Transform (SMT) `io.debezium.transforms.outbox.EventRouter`.

3. **Khởi động Order Service ở chế độ CDC**:
   ```powershell
   .\start-all.ps1 -Cdc
   ```
   Khi bật cờ `-Cdc`, `order-service` sẽ:
   - Kích hoạt Spring profile `cdc` (kết nối PostgreSQL `localhost:5432/orderdb`).
   - Tự động tắt `@Scheduled` polling worker (`order.outbox.mode: cdc`), chuyển giao 100% nhiệm vụ bắn event cho Debezium CDC.
