# BÀI THI: Triển Khai API Stream WebFlux Với Dynamic ChatOptions & Đa Cấu Hình (Local Ollama / Cloud OpenRouter)

---

## PHẦN 1: MÃ NGUỒN JAVA HOÀN CHỈNH & CẤU HÌNH HỆ THỐNG

Dưới đây là mã nguồn đầy đủ của REST Controller `IncidentStreamController` trong môi trường Spring WebFlux, hỗ trợ đa cấu hình (chạy **Local với Ollama `qwen2.5:7b`** hoặc **Cloud với OpenRouter OpenAI `inclusionai/ling-3.0-flash:free`**), ghi đè tham số động cấp request qua `ChatOptions` (`OpenAiChatOptions` / `OllamaOptions`) và thiết lập header `X-Accel-Buffering: no`.

### 1. File `IncidentStreamController.java`

```java
package com.session04_bai4.controller;

import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.ChatOptions;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.ai.ollama.api.OllamaOptions;
import org.springframework.ai.openai.OpenAiChatOptions;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

/**
 * IncidentStreamController cung cấp API Streaming phân tích sự cố Logistics theo thời gian thực (SSE).
 * Hỗ trợ đa profile (local với Ollama qwen2.5:7b hoặc cloud với OpenRouter / OpenAI) qua Spring AI & WebFlux.
 */
@RestController
@RequestMapping("/api/v1/incident")
public class IncidentStreamController {

    private final ChatModel chatModel;

    /**
     * Inject ChatModel tương ứng theo Profile đang active (OllamaChatModel hoặc OpenAiChatModel).
     *
     * @param chatModel Mô hình AI active từ Spring Context
     */
    public IncidentStreamController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    /**
     * Endpoint stream phản hồi phân tích sự cố Logistics theo thời gian thực (SSE).
     * 
     * @param rawMessage Tin nhắn thô mô tả sự cố logistics gửi từ Ban Điều Hành
     * @param temp       Tham số temperature điều chỉnh độ sáng tạo/chính xác (Mặc định 0.5)
     * @param maxTokens  Giới hạn số token tối đa phát sinh cho câu trả lời (Mặc định 1000)
     * @param response   ServerHttpResponse đối tượng thao tác header tầng Spring WebFlux
     * @return Luồng Flux<String> phát ra các token phát sinh liên tục dưới định dạng text/event-stream
     */
    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> streamIncidentAnalysis(
            @RequestParam(name = "rawMessage") String rawMessage,
            @RequestParam(name = "temp", defaultValue = "0.5") Double temp,
            @RequestParam(name = "maxTokens", defaultValue = "1000") Integer maxTokens,
            ServerHttpResponse response
    ) {
        // 1. Cấu hình ghi đè HTTP Header X-Accel-Buffering: no ở tầng WebFlux
        // Ngăn chặn Nginx Reverse Proxy đệm dữ liệu (buffer) làm chậm trễ luồng SSE stream về Client
        response.getHeaders().add("X-Accel-Buffering", "no");

        // 2. Tự động nhận diện loại ChatModel (OpenAI hoặc Ollama) để tạo ChatOptions phù hợp cấp request
        ChatOptions options;
        String modelClassName = chatModel.getClass().getName();

        if (modelClassName.contains("OpenAi") || modelClassName.contains("OpenAI")) {
            options = OpenAiChatOptions.builder()
                    .temperature(temp)
                    .maxTokens(maxTokens)
                    .build();
        } else {
            options = OllamaOptions.builder()
                    .temperature(temp)
                    .numPredict(maxTokens)
                    .build();
        }

        // 3. Đóng gói câu hỏi cùng tham số cấu hình động vào đối tượng Prompt
        Prompt prompt = new Prompt(rawMessage, options);

        // 4. Gọi luồng stream từ mô hình AI active và bóc tách token văn bản
        return chatModel.stream(prompt)
                .map(chatResponse -> {
                    if (chatResponse.getResult() != null && chatResponse.getResult().getOutput() != null) {
                        String text = chatResponse.getResult().getOutput().getText();
                        return text != null ? text : "";
                    }
                    return "";
                });
    }
}
```

---

### 2. Cấu Hình Tầng Resources (`application.yml`, `application-local.yml`, `application-cloud.yml`) & Gradle

#### Cấu hình `src/main/resources/application.yml`
```yaml
spring:
  application:
    name: chat-options-and-data-normalization
  config:
    import: "optional:file:env.yml"
  profiles:
    active: local # default active profile (local | cloud)

  datasource:
    url: jdbc:h2:mem:bookingdb;DB_CLOSE_DELAY=-1;DB_CLOSE_ON_EXIT=FALSE
    driverClassName: org.h2.Driver
    username: sa
    password: 

  h2:
    console:
      enabled: true
      path: /h2-console

  jpa:
    database-platform: org.hibernate.dialect.H2Dialect
    hibernate:
      ddl-auto: update
    show-sql: true
    properties:
      hibernate:
        format_sql: true

server:
  port: 8080
```

#### Cấu hình `src/main/resources/application-local.yml`
```yaml
spring:
  autoconfigure:
    exclude: org.springframework.ai.autoconfigure.openai.OpenAiAutoConfiguration
  ai:
    ollama:
      base-url: http://localhost:11434
      chat:
        options:
          model: qwen2.5:7b
          temperature: 0.5
```

#### Cấu hình `src/main/resources/application-cloud.yml`
```yaml
spring:
  autoconfigure:
    exclude: org.springframework.ai.autoconfigure.ollama.OllamaAutoConfiguration
  ai:
    openai:
      base-url: https://openrouter.ai/api/v1
      api-key: ${OPENAI_API_KEY}
      chat:
        options:
          model: inclusionai/ling-3.0-flash:free
          temperature: 0.5
```

#### File `build.gradle`
```groovy
plugins {
    id 'java'
    id 'org.springframework.boot' version '3.3.5'
    id 'io.spring.dependency-management' version '1.1.6'
}

group = 'com'
version = '0.0.1-SNAPSHOT'

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(17)
    }
}

repositories {
    mavenCentral()
    maven { url 'https://repo.spring.io/milestone' }
}

dependencies {
    implementation 'org.springframework.boot:spring-boot-starter-webflux'
    implementation 'org.springframework.ai:spring-ai-ollama-spring-boot-starter:1.0.0-M6'
    implementation 'org.springframework.ai:spring-ai-openai-spring-boot-starter:1.0.0-M6'
    testImplementation 'org.springframework.boot:spring-boot-starter-test'
    testRuntimeOnly 'org.junit.platform:junit-platform-launcher'
}
```

---

## PHẦN 2: BÀI VIẾT SO SÁNH CHUYÊN SÂU HIỆU NĂNG GIỮA WEBFLUX VÀ WEB MVC KHÔNG STREAMING LLM TOKENS

### 1. Tổng Quan Kiến Trúc Nền Tảng (Thread Model Comparison)

Khi tích hợp các Mô hình Ngôn ngữ Lớn (LLM - như Ollama `qwen2.5:7b` hoặc Cloud OpenRouter) vào hệ thống doanh nghiệp, đặc thù lớn nhất của tác vụ là **High I/O Latency** (Độ trễ I/O cao). Một câu trả lời LLM đầy đủ có thể mất từ **3 đến 30 giây** để hoàn tất sinh toàn bộ token.

Sự khác biệt cốt lõi về hiệu năng và quản lý tài nguyên hệ thống giữa **Spring Web MVC (Synchronous/Blocking)** và **Spring WebFlux (Asynchronous/Non-blocking)** được thể hiện qua bảng dưới đây:

| Tiêu chí | Spring Web MVC (Tomcat/Servlet) | Spring WebFlux (Netty/Reactive) |
| :--- | :--- | :--- |
| **Mô hình Thread** | Thread-per-Request (One thread per connection) | Event Loop Model (Non-blocking I/O) |
| **Kích thước Thread Pool** | Mặc định 200 Worker Threads (Tomcat) | Cố định theo số CPU Cores (ví dụ: `2 * Cores`) |
| **Trạng thái Thread khi chờ LLM** | **BLOCKED**: Thread nằm chờ token trả về từ API/Ollama | **AVAILABLE**: Thread phát lệnh gửi HTTP rồi giải phóng ngay |
| **Khả năng chịu tải (Concurrency)** | Bị giới hạn bởi kích thước Thread Pool (Nghẽn cổ chai C10K) | Xử lý hàng chục nghìn kết nối đồng thời (C100K+) |
| **Memory Footprint** | Rất cao (~1MB RAM Stack Memory cho mỗi Thread) | Rất thấp (Không tốn stack memory cho các thread treo chờ) |
| **Cơ chế Điều khiển Luồng** | Không có (Hoặc tự buffer trong bộ nhớ) | **Backpressure** tuân thủ chuẩn Reactive Streams |

---

### 2. Phân Tích Chuyên Sâu Từng Tác Động Hệ Thống

#### 2.1. Hiện Tượng Cạn Kiệt Thread Pool (Thread Starvation) Trong Web MVC
* **Cơ chế Web MVC**: Trong Spring Web MVC chạy trên Servlet Container (Tomcat), mỗi request gửi từ client sẽ chiếm trọn 1 Worker Thread trong Thread Pool.
* **Tịch thu tài nguyên**: Khi gọi LLM (như `qwen2.5:7b` hoặc Cloud API) với luồng stream kéo dài 10–20 giây, Worker Thread đó hoàn toàn bị "khóa cứng" (Block) chỉ để đợi từng byte token truyền về qua socket HTTP.
* **Cổ chai hệ thống**: Nếu có 200 request đồng thời gọi API phân tích sự cố, toàn bộ 200 Thread của Tomcat sẽ bị chiếm dụng sạch. Request thứ 201 sẽ bị đẩy vào hàng đợi (Queue) hoặc bị trả về lỗi `503 Service Unavailable` / `Timeout`. Hệ thống rơi vào trạng thái đóng băng dù CPU usage của Web Server có thể đang rất rảnh rỗi!

#### 2.2. Cơ Chế Non-blocking Event Loop Của Spring WebFlux
* **Cơ chế WebFlux**: Xây dựng trên thư viện Reactor và Web Server Netty. Kích thước Thread Pool nhỏ gọn (ví dụ: 8–16 threads trên Server 8 cores).
* **Bất đồng bộ tuyệt đối**: Khi client gửi request đến `/api/v1/incident/stream`, EventLoop Thread tiếp nhận request, khởi tạo kết nối HTTP Client bất đồng bộ (WebClient) tới LLM Provider (Ollama / OpenRouter), sau đó **ngay lập tức giải phóng Thread** đó để quay sang phục vụ hàng nghìn request mới khác.
* **Xử lý sự kiện (Event-Driven)**: Mỗi khi LLM sinh ra một token mới và phát trên Network Socket, một sự kiện (Event) được kích hoạt và EventLoop chỉ tốn vài microsecond để xả token đó về cho Client qua Server-Sent Events (SSE). 

#### 2.3. Xử Lý Backpressure (Áp Lực Phản Tác Dụng) & Bộ Nhớ RAM
* Khi streaming tốc độ cao hoặc client mạng chậm (ví dụ: giao diện thiết bị di động trong kho bãi sóng yếu), tốc độ sinh token của LLM có thể nhanh hơn tốc độ tiêu thụ của Client.
* Trong **WebMVC**, nếu xả streaming không kiểm soát, dữ liệu buộc phải nằm đệm trong RAM của JVM Server, dễ gây ra hiện tượng tràn bộ nhớ **OutOfMemoryError (OOM)** khi số lượng kết nối lớn.
* Trong **WebFlux**, giao thức **Reactive Streams** hỗ trợ **Backpressure** nâng cao (`Subscription.request(n)`). Subscriber (Client) sẽ điều tiết trực tiếp nhu cầu cho Publisher (Server/Ollama), đảm bảo Server chỉ đọc và phát dữ liệu đúng bằng tốc độ mà Client có thể tiêu thụ, giữ bộ nhớ RAM luôn ở ngưỡng tối ưu an toàn.

#### 2.4. Vai Trò Cốt Lõi Của HTTP Header `X-Accel-Buffering: no`
* Trong kiến trúc thực tế của hệ thống Logistics, các dịch vụ ứng dụng thường được đặt sau **Nginx Reverse Proxy**.
* Mặc định, Nginx sử dụng cơ chế **Proxy Buffering** (tự động đệm dữ liệu response vào bộ nhớ đệm 4KB/8KB trước khi gửi cho Client).
* **Hậu quả tiêu cực**: Nếu không tắt buffering, luồng token SSE từ WebFlux phát ra từng từ sẽ bị Nginx giữ lại đệm cho đến khi đầy 4KB hoặc kết thúc request mới xả ra một lượt. Điều này biến API streaming từ thời gian thực thành phản hồi lô (Batch response), khiến giao diện điều hành Logistics bị đơ toàn bộ.
* **Giải pháp tầng WebFlux**: Việc bổ sung `response.getHeaders().add("X-Accel-Buffering", "no");` ra lệnh trực tiếp cho Nginx tắt bỏ bộ đệm proxy ngay lập tức, cho phép từng token nhỏ lẻ lập tức đi xuyên qua Nginx tới màn hình Ban điều hành theo thời gian thực mà không bị trễ.

---

## PHẦN 3: MINH CHỨNG CHẠY THỰC TẾ (CONSOLE LOGS)

### 1. Log Console Khởi Động Ứng Dụng Spring Boot WebFlux (Profile `local` Active)

```log
  .   ____          _            __ _ _
 /\\ / ___'_ __ _ _(_)_ __  __ _ \ \ \ \
( ( )\___ | '_ | '_| | '_ \/ _` | \ \ \ \
 \\/  ___)| |_)| | | | | || (_| |  ) ) ) )
  '  |____| .__|_| |_|_| |_\__, | / / / /
 =========|_|==============|___/=/_/_/_/

 :: Spring Boot ::                (v3.3.5)

2026-08-18T07:47:40.629+07:00  INFO 23944 --- [chat-options-and-data-normalization] [           main] c.s.Session04Bai4Application             : Starting Session04Bai4Application using Java 17.0.12 with PID 23944 (D:\IT213\Session04\Session04_Bai4\Session04_Bai4\build\classes\java\main started by GIA HUY in D:\IT213\Session04\Session04_Bai4\Session04_Bai4)
2026-08-18T07:47:40.630+07:00  INFO 23944 --- [chat-options-and-data-normalization] [           main] c.s.Session04Bai4Application             : The following 1 profile is active: "local"
2026-08-18T07:47:42.205+07:00  INFO 23944 --- [chat-options-and-data-normalization] [           main] o.s.b.web.embedded.netty.NettyWebServer  : Netty started on port 8080 (http)
2026-08-18T07:47:42.219+07:00  INFO 23944 --- [chat-options-and-data-normalization] [           main] c.s.Session04Bai4Application             : Started Session04Bai4Application in 2.032 seconds (process running for 2.341)
```

---

### 2. Log Console Gọi API Endpoint Stream Nhận Phản Hồi SSE Thành Công

Lệnh thực thi `curl` gọi API endpoint stream với tham số động `temp=0.7` và `maxTokens=100`:

```bash
curl.exe -i -N "http://localhost:8080/api/v1/incident/stream?rawMessage=Phan+tich+su+co+tac+nghen+hang+hai&temp=0.7&maxTokens=100"
```

**Log Console Phản Hồi SSE Nhận Được Trực Tiếp (Phát sinh từng Token theo thời gian thực):**

```http
HTTP/1.1 200 OK
transfer-encoding: chunked
X-Accel-Buffering: no
Content-Type: text/event-stream;charset=UTF-8

data:Ph

data:ân

data: tích

data: sự

data: ảnh

data: hưởng

data: của

data: ngành

data: hàng

data: hải

data: là

data: một

data: vấn

data: đề

data: rộng

data: lớn

data:,

data: b

data:ao

data: gồm

data: nhiều

data: kh

data:ía

data: cạnh

data: khác

data: nh

data:au

data:.

data: Tôi

data: sẽ

data: cố

data: gắng

data: c

data:ung

data: cấp

data: một

data: phân

data: tích

data: tổng

data: qu

data:át

data: về

data: sự

data: ảnh

data: hưởng

data: của

data: ngành

data: hàng

data: hải

data::
```

---
