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
 * [Job 1 수동 실행 REST 컨트롤러]
 * - app.batch.mode=web 일 때만 활성화됨 (포트 8091)
 * - Body 또는 Query Parameter로 topic(필수), maxWords(필수), topicNameKo(신규 주제 시 필수), force(선택) 전달
 */
@RestController
@RequestMapping("/api/batch/words")
@RequiredArgsConstructor
@ConditionalOnProperty(name = "app.batch.mode", havingValue = "web")
public class WordAutoCollectController {

    private final BatchJobExecutor batchJobExecutor;

    public record WordCollectRequest(String topic, String topicNameKo, Integer maxWords, Boolean force) {}

    @PostMapping("/collect")
    public ResponseEntity<BatchRunResponse> runWordAutoCollect(
            @RequestParam(name = "topic", required = false) String topicParam,
            @RequestParam(name = "topicNameKo", required = false) String topicNameKoParam,
            @RequestParam(name = "maxWords", required = false) Integer maxWordsParam,
            @RequestParam(name = "force", required = false) Boolean forceParam,
            @RequestBody(required = false) WordCollectRequest request) {

        String topic = firstNonBlank(request != null ? request.topic() : null, topicParam);
        if (topic == null) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "[입력 필요] topic 파라미터는 필수입니다.");
        }

        Integer maxWords = (request != null && request.maxWords() != null) ? request.maxWords() : maxWordsParam;
        if (maxWords == null || maxWords <= 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "[입력 필요] maxWords는 1 이상의 숫자여야 합니다.");
        }

        String topicNameKo = firstNonBlank(request != null ? request.topicNameKo() : null, topicNameKoParam);
        Boolean force = (request != null && request.force() != null) ? request.force() : forceParam;

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", topic);
        params.put("maxWords", maxWords);
        if (topicNameKo != null) {
            params.put("topicNameKo", topicNameKo);
        }
        if (Boolean.TRUE.equals(force)) {
            params.put("force", "true");
        }

        JobExecution execution = batchJobExecutor.run("wordAutoCollectJob", params);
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