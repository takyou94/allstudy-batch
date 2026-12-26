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

/**
 * [Job 1 수동 실행 REST 컨트롤러]
 * - app.batch.mode=web 일 때만 활성화됨 (포트 8091)
 * - Body 또는 Query Parameter로 topic(기본 travel), topicNameKo(선택), maxWords(기본 10) 수기 입력
 */
@RestController
@RequestMapping("/api/batch/words")
@RequiredArgsConstructor
@ConditionalOnProperty(name = "app.batch.mode", havingValue = "web")
public class WordAutoCollectController {

    private static final String DEFAULT_TOPIC = "travel";
    private static final int DEFAULT_MAX_WORDS = 10;

    private final BatchJobExecutor batchJobExecutor;

    public record WordCollectRequest(String topic, String topicNameKo, Integer maxWords) {}

    /**
     * 영단어·발음·예문 수집 배치 수동 실행
     * - 예 1) POST /api/batch/words/collect?topic=hospital&topicNameKo=병원·건강&maxWords=15
     * - 예 2) POST /api/batch/words/collect  Body: {"topic": "cafe", "maxWords": 15}
     */
    @PostMapping("/collect")
    public ResponseEntity<BatchRunResponse> runWordAutoCollect(
            @RequestParam(name = "topic", required = false) String topicParam,
            @RequestParam(name = "topicNameKo", required = false) String topicNameKoParam,
            @RequestParam(name = "maxWords", required = false) Integer maxWordsParam,
            @RequestBody(required = false) WordCollectRequest request) {

        String reqTopic = (request != null && request.topic() != null && !request.topic().isBlank())
                ? request.topic().trim() : topicParam;
        String topic = (reqTopic != null && !reqTopic.isBlank()) ? reqTopic : DEFAULT_TOPIC;

        String reqTopicKo = (request != null && request.topicNameKo() != null && !request.topicNameKo().isBlank())
                ? request.topicNameKo().trim() : topicNameKoParam;

        Integer reqMax = (request != null && request.maxWords() != null)
                ? request.maxWords() : maxWordsParam;
        int maxWords = (reqMax != null && reqMax > 0) ? reqMax : DEFAULT_MAX_WORDS;

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", topic);
        params.put("maxWords", maxWords);
        if (reqTopicKo != null && !reqTopicKo.isBlank()) {
            params.put("topicNameKo", reqTopicKo);
        }

        JobExecution execution = batchJobExecutor.run("wordAutoCollectJob", params);
        return ResponseEntity.ok(BatchRunResponse.from(execution));
    }
}