package com.allstudy.batch.client;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

/**
 * [Datamuse 외부 API 클라이언트]
 * - 무료 / API 키 불필요
 * - 지정한 주제(예: travel, cafe)와 연관된 영단어 목록 및 사용 빈도 점수(f:)를 자동 조회
 */
@Slf4j
@Component
public class DatamuseClient {

    private final RestClient restClient;

    public DatamuseClient(@Qualifier("datamuseRestClient") RestClient restClient) {
        this.restClient = restClient;
    }

    /** 수집된 단어 시드와 빈도 점수 DTO */
    public record WordSeed(String word, BigDecimal frequencyScore) {}

    private record DatamuseItem(String word, List<String> tags) {}

    /** 주제 키워드로 연관 영단어 최대 maxWords건 조회 (알파벳 2~30자 단일 단어만 필터링) */
    public List<WordSeed> fetchByTopic(String topic, int maxWords) {
        // 공백/하이픈 포함 어구가 필터링될 것을 감안해 넉넉히 조회 후 maxWords건으로 제한
        int fetchMax = Math.min(Math.max(maxWords * 3, 20), 100);

        DatamuseItem[] items = restClient.get()
                .uri(uriBuilder -> uriBuilder
                        .path("/words")
                        .queryParam("ml", topic)
                        .queryParam("md", "f")
                        .queryParam("max", fetchMax)
                        .build())
                .retrieve()
                .body(DatamuseItem[].class);

        if (items == null || items.length == 0) {
            log.warn("[Datamuse] 응답이 비어 있습니다 - topic={}, param=ml, max={}", topic, fetchMax);
            return List.of();
        }

        List<WordSeed> seeds = Arrays.stream(items)
                .filter(i -> i.word() != null && i.word().matches("^[a-zA-Z]{2,30}$"))
                .map(i -> new WordSeed(i.word(), parseFreq(i.tags())))
                .limit(maxWords)
                .toList();

        log.info("[Datamuse] topic={} | 원본 {}건 -> 필터 후 {}건 (maxWords={})",
                topic, items.length, seeds.size(), maxWords);
        return seeds;
    }

    /** Datamuse tags 배열에서 'f:12.345' 형태의 빈도 점수를 숫자로 파싱 */
    private BigDecimal parseFreq(List<String> tags) {
        if (tags == null) return null;
        return tags.stream()
                .filter(t -> t.startsWith("f:"))
                .findFirst()
                .map(t -> new BigDecimal(t.substring(2)))
                .orElse(null);
    }
}