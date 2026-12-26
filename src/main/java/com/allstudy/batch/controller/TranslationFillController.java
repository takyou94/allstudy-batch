package com.allstudy.batch.controller;

import com.allstudy.batch.common.BatchJobExecutor;
import java.util.LinkedHashMap;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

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

        String targetLang = firstNonBlank(request != null ? request.targetLang() : null, targetLangParam, "ko");
        String topic = firstNonBlank(request != null ? request.topic() : null, topicParam, "");
        String retranslate = firstNonBlank(request != null ? request.retranslateSource() : null, retranslateParam, "");
        Integer reqMax = (request != null && request.maxItems() != null) ? request.maxItems() : maxItemsParam;
        int maxItems = (reqMax != null && reqMax > 0) ? reqMax : 30;

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("targetLang", targetLang);
        params.put("maxItems", maxItems);
        if (!topic.isBlank()) params.put("topic", topic);
        if (!retranslate.isBlank()) params.put("retranslateSource", retranslate);

        JobExecution execution = batchJobExecutor.run("translationFillJob", params);
        return ResponseEntity.ok(BatchRunResponse.from(execution));
    }

    private String firstNonBlank(String primary, String secondary, String fallback) {
        if (primary != null && !primary.isBlank()) return primary.trim();
        if (secondary != null && !secondary.isBlank()) return secondary.trim();
        return fallback;
    }
}