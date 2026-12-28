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
 * - rel_trg+topics(실전 연상 어휘)와 ml(핵심 유의어·동사)을 혼합 조회
 * - 이미 수집/스킵된 단어(excludeWords)는 제외하고 신규 후보 + 메타 통계(poolSize, remainingCount) 반환
 */
@Slf4j
@Component
public class DatamuseClient {

    /** 실생활 빈출 어휘 우선 기준 (Datamuse 100만 단어당 등장 빈도 f: >= 1.0) */
    private static final BigDecimal MIN_COMMON_FREQ = BigDecimal.ONE;
    /** Datamuse API 공식 max 상한 */
    private static final int MAX_FETCH_LIMIT = 1000;

    private final RestClient restClient;

    public DatamuseClient(@Qualifier("datamuseRestClient") RestClient restClient) {
        this.restClient = restClient;
    }

    /** 수집된 단어 시드와 빈도 점수 DTO */
    public record WordSeed(String word, BigDecimal frequencyScore) {}

    /** 전체 풀 크기·잔여 후보 수·선별 후보 목록을 함께 담는 응답 DTO */
    public record DatamuseFetchResult(int poolSize, int remainingCount, List<WordSeed> candidates) {}

    private record DatamuseItem(String word, List<String> tags) {}

    /** 기존 호출 호환용 오버로드 */
    public List<WordSeed> fetchByTopic(String topic, int maxWords) {
        return fetchByTopic(topic, maxWords, Set.of());
    }

    /** 기존 호출 호환용 오버로드 */
    public List<WordSeed> fetchByTopic(String topic, int maxWords, Set<String> excludeWords) {
        return fetchByTopicWithMeta(topic, maxWords, excludeWords).candidates();
    }

    /**
     * 주제 키워드로 기수집/스킵 단어(excludeWords)를 제외한 신규 후보 최대 maxCandidates건과
     * 전체 후보 풀 크기(poolSize)·제외 후 잔여 후보 수(remainingCount)를 함께 조회
     */
    public DatamuseFetchResult fetchByTopicWithMeta(String topic, int maxCandidates, Set<String> excludeWords) {
        Set<String> excluded = new LinkedHashSet<>();
        if (excludeWords != null) {
            for (String w : excludeWords) {
                if (w != null && !w.isBlank()) {
                    excluded.add(w.trim().toLowerCase(Locale.ROOT));
                }
            }
        }

        // 1) 전체 풀 및 잔여 후보 수를 정확히 산출하기 위해 상한(1000) 기준으로 조회
        List<WordSeed> triggered = normalizeAndPrioritize(
                fetchRaw("rel_trg", topic, topic, MAX_FETCH_LIMIT));
        List<WordSeed> similar = normalizeAndPrioritize(
                fetchRaw("ml", topic, null, MAX_FETCH_LIMIT));

        if (triggered.isEmpty() && similar.isEmpty()) {
            log.warn("[Datamuse] 응답이 비어 있습니다 - topic={}, max={}", topic, MAX_FETCH_LIMIT);
            return new DatamuseFetchResult(0, 0, List.of());
        }

        // 2) 전체 고유 후보 풀 및 제외 후 실제 잔여 후보 수 집계
        Set<String> uniquePool = new LinkedHashSet<>();
        triggered.forEach(s -> uniquePool.add(s.word().toLowerCase(Locale.ROOT)));
        similar.forEach(s -> uniquePool.add(s.word().toLowerCase(Locale.ROOT)));

        int poolSize = uniquePool.size();
        int remainingCount = 0;
        for (String w : uniquePool) {
            if (!excluded.contains(w)) {
                remainingCount++;
            }
        }

        // 3) 기존/스킵 단어를 건너뛰며 연상 어휘(2) : 유의어(1) 비율로 버퍼(maxCandidates)만큼 선별
        List<WordSeed> merged = mergeBalanced(triggered, similar, maxCandidates, excluded);

        log.info("[Datamuse] topic={} | 풀={}건(연상 {} + 유의 {}), 제외={}건, 잔여={}건 -> 버퍼 선별={}건 (상한={})",
                topic, poolSize, triggered.size(), similar.size(),
                excluded.size(), remainingCount, merged.size(), maxCandidates);
        return new DatamuseFetchResult(poolSize, remainingCount, merged);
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

    /** 알파벳 단일 단어만 필터링하고 실사용 빈도(f >= 1.0) 단어를 앞쪽에 배치 */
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

    /** 기수집·스킵 단어를 제외하고 연상 어휘 2개 : 유의어 1개 비율로 최대 maxWords건 병합 */
    private List<WordSeed> mergeBalanced(
            List<WordSeed> primary,
            List<WordSeed> secondary,
            int maxWords,
            Set<String> excluded) {

        List<WordSeed> result = new ArrayList<>(maxWords);
        Set<String> seen = new LinkedHashSet<>(excluded);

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