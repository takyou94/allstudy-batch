package com.allstudy.batch.client;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

/**
 * [Datamuse 외부 API 클라이언트]
 * - 무료 / API 키 불필요
 * - rel_trg+topics(실전 연상 어휘)와 ml(핵심 유의어·동사)을 혼합 조회해
 *   희귀 어휘 편중을 줄이고 사용 빈도(f:) 기준 실용 단어를 우선 반환
 */
@Slf4j
@Component
public class DatamuseClient {

    /** 실생활 빈출 어휘 우선 기준 (Datamuse 100만 단어당 등장 빈도 f: >= 1.0) */
    private static final BigDecimal MIN_COMMON_FREQ = BigDecimal.ONE;
    private static final int MAX_FETCH_LIMIT = 200;

    private final RestClient restClient;

    public DatamuseClient(@Qualifier("datamuseRestClient") RestClient restClient) {
        this.restClient = restClient;
    }

    /** 수집된 단어 시드와 빈도 점수 DTO */
    public record WordSeed(String word, BigDecimal frequencyScore) {}

    private record DatamuseItem(String word, List<String> tags) {}

    /** 주제 키워드로 실전 연상 어휘 + 핵심 유의어를 혼합해 최대 maxWords건 조회 */
    public List<WordSeed> fetchByTopic(String topic, int maxWords) {
        int fetchMax = Math.min(Math.max(maxWords * 3, 30), MAX_FETCH_LIMIT);

        // 1) 주제 한정 연상 어휘 (예: travel -> passport, visa, tourism, luggage, hotel 등)
        List<WordSeed> triggered = normalizeAndPrioritize(
                fetchRaw("rel_trg", topic, topic, fetchMax));

        // 2) 핵심 유의어·관련 동사 (예: travel -> journey, trip, tour, move 등)
        List<WordSeed> similar = normalizeAndPrioritize(
                fetchRaw("ml", topic, null, fetchMax));

        if (triggered.isEmpty() && similar.isEmpty()) {
            log.warn("[Datamuse] 응답이 비어 있습니다 - topic={}, max={}", topic, fetchMax);
            return List.of();
        }

        // 3) 연상 어휘(2) : 유의어(1) 비율로 중복 제거하며 교차 병합
        List<WordSeed> merged = mergeBalanced(triggered, similar, maxWords);

        log.info("[Datamuse] topic={} | 연상어 {}건 + 유의어 {}건 -> 최종 {}건 (maxWords={})",
                topic, triggered.size(), similar.size(), merged.size(), maxWords);
        return merged;
    }

    private DatamuseItem[] fetchRaw(String primaryParam, String query, String topicFilter, int fetchMax) {
        try {
            DatamuseItem[] items = restClient.get()
                    .uri(uriBuilder -> {
                        var builder = uriBuilder
                                .path("/words")
                                .queryParam(primaryParam, query)
                                .queryParam("md", "f")
                                .queryParam("max", fetchMax);
                        if (topicFilter != null && !topicFilter.isBlank()) {
                            builder.queryParam("topics", topicFilter);
                        }
                        return builder.build();
                    })
                    .retrieve()
                    .body(DatamuseItem[].class);
            return items != null ? items : new DatamuseItem[0];
        } catch (Exception e) {
            log.warn("[Datamuse] 조회 실패 - param={}, query={}, msg={}", primaryParam, query, e.getMessage());
            return new DatamuseItem[0];
        }
    }

    /**
     * 알파벳 단일 단어만 필터링하고, Datamuse 연관도 순서를 유지한 채
     * 실사용 빈도(f >= 1.0) 단어를 앞쪽, 희귀 단어(f < 1.0)를 뒤쪽으로 배치
     */
    private List<WordSeed> normalizeAndPrioritize(DatamuseItem[] items) {
        List<WordSeed> common = new ArrayList<>();
        List<WordSeed> rare = new ArrayList<>();

        Arrays.stream(items)
                .filter(i -> i.word() != null && i.word().matches("^[a-zA-Z]{2,30}$"))
                .map(i -> new WordSeed(i.word(), parseFreq(i.tags())))
                .forEach(seed -> {
                    if (seed.frequencyScore() != null
                            && seed.frequencyScore().compareTo(MIN_COMMON_FREQ) >= 0) {
                        common.add(seed);
                    } else {
                        rare.add(seed);
                    }
                });

        List<WordSeed> ordered = new ArrayList<>(common.size() + rare.size());
        ordered.addAll(common);
        ordered.addAll(rare);
        return ordered;
    }

    /** 연상 어휘 2개 : 유의어 1개 비율로 중복 없이 최대 maxWords건 병합 */
    private List<WordSeed> mergeBalanced(List<WordSeed> primary, List<WordSeed> secondary, int maxWords) {
        List<WordSeed> result = new ArrayList<>(maxWords);
        Set<String> seen = new LinkedHashSet<>();

        int i = 0;
        int j = 0;
        while (result.size() < maxWords && (i < primary.size() || j < secondary.size())) {
            int pickedPrimary = 0;
            while (pickedPrimary < 2 && i < primary.size() && result.size() < maxWords) {
                WordSeed candidate = primary.get(i++);
                if (seen.add(candidate.word().toLowerCase(Locale.ROOT))) {
                    result.add(candidate);
                    pickedPrimary++;
                }
            }
            int pickedSecondary = 0;
            while (pickedSecondary < 1 && j < secondary.size() && result.size() < maxWords) {
                WordSeed candidate = secondary.get(j++);
                if (seen.add(candidate.word().toLowerCase(Locale.ROOT))) {
                    result.add(candidate);
                    pickedSecondary++;
                }
            }
        }
        return result;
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