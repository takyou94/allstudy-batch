package com.allstudy.batch.controller;

import com.allstudy.batch.common.BatchJobExecutor;
import java.util.LinkedHashMap;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * [Job 2 수동 실행 REST 컨트롤러]
 * - app.batch.mode=web 일 때만 활성화됨 (포트 8091)
 * - 필수: targetLang, maxItems / 선택 필터: topic, retranslateSource
 */
@RestController
@RequestMapping("/api/batch/translations")
@RequiredArgsConstructor
@ConditionalOnProperty(name = "app.batch.mode", havingValue = "web")
public class TranslationFillController {

    private final BatchJobExecutor batchJobExecutor;

    public record TranslationFillRequest(
            String targetLang,
            String topic,
            Integer maxItems,
            String retranslateSource
    ) {}

    @PostMapping("/fill")
    public ResponseEntity<BatchRunResponse> runTranslationFill(
            @RequestParam(name = "targetLang", required = false) String targetLangParam,
            @RequestParam(name = "topic", required = false) String topicParam,
            @RequestParam(name = "maxItems", required = false) Integer maxItemsParam,
            @RequestParam(name = "retranslateSource", required = false) String retranslateParam,
            @RequestBody(required = false) TranslationFillRequest request) {

        String targetLang = firstNonBlank(request != null ? request.targetLang() : null, targetLangParam);
        if (targetLang == null) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "[입력 필요] targetLang 파라미터는 필수입니다.");
        }

        Integer maxItems = (request != null && request.maxItems() != null) ? request.maxItems() : maxItemsParam;
        if (maxItems == null || maxItems <= 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "[입력 필요] maxItems는 1 이상의 숫자여야 합니다.");
        }

        String topic = firstNonBlank(request != null ? request.topic() : null, topicParam);
        String retranslate = firstNonBlank(request != null ? request.retranslateSource() : null, retranslateParam);

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("targetLang", targetLang);
        params.put("maxItems", maxItems);
        if (topic != null) {
            params.put("topic", topic);
        }
        if (retranslate != null) {
            params.put("retranslateSource", retranslate);
        }

        JobExecution execution = batchJobExecutor.run("translationFillJob", params);
        return ResponseEntity.ok(BatchRunResponse.from(execution));
    }

    private String firstNonBlank(String primary, String fallback) {
        if (primary != null && !primary.isBlank()) {
            return primary.trim();
        }
        if (fallback != null && !fallback.isBlank()) {
            return fallback.trim();
        }
        return null;
    }
}