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

    public IncidentStreamController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    /**
     * Endpoint stream phản hồi phân tích sự cố Logistics theo thời gian thực (SSE).
     * 
     * @param rawMessage Tin nhắn thô về sự cố logistics
     * @param temp       Độ sáng tạo / ngẫu nhiên của mô hình (Mặc định 0.5)
     * @param maxTokens  Giới hạn số token tối đa phát sinh (Mặc định 1000)
     * @param response   ServerHttpResponse để thiết lập HTTP Header tầng WebFlux
     * @return Luồng Flux<String> định dạng Server-Sent Events (text/event-stream)
     */
    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> streamIncidentAnalysis(
            @RequestParam(name = "rawMessage") String rawMessage,
            @RequestParam(name = "temp", defaultValue = "0.5") Double temp,
            @RequestParam(name = "maxTokens", defaultValue = "1000") Integer maxTokens,
            ServerHttpResponse response
    ) {
        // Cấu hình HTTP header X-Accel-Buffering: no ở tầng WebFlux
        // Ngăn chặn Nginx Reverse Proxy đệm dữ liệu làm trôi luồng SSE stream
        response.getHeaders().add("X-Accel-Buffering", "no");

        // Tự động nhận diện mô hình active (OpenAI hoặc Ollama) để xây dựng ChatOptions phù hợp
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

        // Khởi tạo Prompt chứa nội dung và tùy chọn cấu hình động
        Prompt prompt = new Prompt(rawMessage, options);

        // Trả về luồng token phát sinh theo thời gian thực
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
