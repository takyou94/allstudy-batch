package com.allstudy.batch.job.word;

import com.allstudy.batch.client.DatamuseClient;
import com.allstudy.batch.client.FreeDictionaryClient;
import com.allstudy.batch.common.HashNormalizer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.infrastructure.item.ItemProcessor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * [Job 1 Processor: Free Dictionary API 호출 및 학습 데이터 정제]
 * - Reader에서 받은 단어마다 Free Dictionary API를 호출해 발음(IPA)·원어민 MP3·품사·뜻·예문 파싱
 * - 전체 entry를 스캔해 품사별(VERB -> NOUN -> ADJ -> ADV 순)로 예문 있는 핵심 의미를 최대 3건 분산 선별
 * - 사전에 없거나 유효 의미가 없으면 null 반환(Spring Batch 필터링)
 */
@Slf4j
@Component
@StepScope
public class WordAutoCollectProcessor implements ItemProcessor<DatamuseClient.WordSeed, CollectedWordBundle> {

    private static final int MAX_SENSES = 3;
    private static final List<String> POS_PRIORITY = List.of("VERB", "NOUN", "ADJ", "ADV");

    private final FreeDictionaryClient freeDictClient;
    private final ObjectMapper objectMapper;
    private final String topicCode;

    public WordAutoCollectProcessor(
            FreeDictionaryClient freeDictClient,
            ObjectMapper objectMapper,
            @Value("#{jobParameters['topic'] ?: 'travel'}") String topicCode) {
        this.freeDictClient = freeDictClient;
        this.objectMapper = objectMapper;
        this.topicCode = HashNormalizer.normalizeWord(topicCode);
    }

    @Override
    public CollectedWordBundle process(DatamuseClient.WordSeed seed) throws Exception {
        // 무료 API 과호출(429) 방지용 경량 딜레이
        Thread.sleep(250);

        String normalized = HashNormalizer.normalizeWord(seed.word());
        String rawJson = freeDictClient.fetchRawEntry(normalized).orElse(null);
        if (rawJson == null) return null;

        JsonNode root = objectMapper.readTree(rawJson);
        if (!root.isArray() || root.isEmpty()) return null;

        // 1) 대표 IPA 발음기호 및 원어민 MP3 오디오 URL 추출 (전체 entry 순회, 미국 발음 우선)
        String phoneticText = "";
        String audioUrl = null;
        String audioLocale = "en-US";

        for (JsonNode entry : root) {
            if (phoneticText.isBlank()) {
                phoneticText = entry.path("phonetic").asString("");
            }
            for (JsonNode p : entry.path("phonetics")) {
                if (phoneticText.isBlank() && !p.path("text").asString("").isBlank()) {
                    phoneticText = p.path("text").asString("");
                }
                String candidate = HashNormalizer.normalizeUrl(p.path("audio").asString(""));
                if (candidate != null) {
                    if (audioUrl == null || (!audioUrl.contains("-us.") && candidate.contains("-us."))) {
                        audioUrl = candidate;
                        audioLocale = candidate.contains("-uk.") ? "en-GB" : "en-US";
                    }
                }
            }
        }

        // 2) 전체 entry에서 품사별 영영 정의 및 실사용 예문(example) 추출 (중복 정의 제거)
        Map<String, List<CollectedWordBundle.SenseItem>> byPos = new LinkedHashMap<>();
        Set<String> seenKeys = new LinkedHashSet<>();

        for (JsonNode entry : root) {
            for (JsonNode m : entry.path("meanings")) {
                String pos = mapPartOfSpeech(m.path("partOfSpeech").asString(""));
                for (JsonNode d : m.path("definitions")) {
                    String def = d.path("definition").asString("").trim();
                    String example = d.path("example").asString("").trim();
                    if (def.isBlank()) continue;

                    String senseHash = HashNormalizer.senseHash(def);
                    if (!seenKeys.add(pos + ":" + senseHash)) continue;

                    byPos.computeIfAbsent(pos, k -> new ArrayList<>())
                            .add(new CollectedWordBundle.SenseItem(
                                    pos,
                                    def,
                                    senseHash,
                                    example.isBlank() ? null : example
                            ));
                }
            }
        }
        if (byPos.isEmpty()) return null;

        // 3) 품사별로 예문 있는 뜻을 우선 정렬한 뒤, 품사 간 라운드 로빈으로 최대 3건 분산 선택
        List<CollectedWordBundle.SenseItem> senses = selectBalancedSenses(byPos, MAX_SENSES);

        long exampleCount = senses.stream().filter(s -> s.exampleSentence() != null).count();
        List<String> selectedPos = senses.stream().map(CollectedWordBundle.SenseItem::partOfSpeech).toList();
        log.info("[WordProcessor] 정제 완료: {} (의미 {}건, 품사={}, 예문 {}건, 오디오={})",
                normalized, senses.size(), selectedPos, exampleCount, audioUrl != null);

        return new CollectedWordBundle(
                topicCode,
                seed.word(),
                normalized,
                seed.frequencyScore(),
                rawJson,
                HashNormalizer.sha256(rawJson),
                phoneticText.isBlank() ? null : phoneticText,
                audioUrl,
                audioLocale,
                senses
        );
    }

    /**
     * 품사 편중 방지 추출기:
     * - 각 품사 내부는 예문이 있는 정의를 우선 정렬
     * - VERB -> NOUN -> ADJ -> ADV -> 기타 품사 순으로 1개씩 번갈아 최대 maxSenses건 선택
     */
    private List<CollectedWordBundle.SenseItem> selectBalancedSenses(
            Map<String, List<CollectedWordBundle.SenseItem>> byPos, int maxSenses) {

        byPos.values().forEach(list ->
                list.sort(Comparator.comparing(s -> s.exampleSentence() == null)));

        List<String> orderedPos = new ArrayList<>();
        for (String p : POS_PRIORITY) {
            if (byPos.containsKey(p)) {
                orderedPos.add(p);
            }
        }
        for (String p : byPos.keySet()) {
            if (!orderedPos.contains(p)) {
                orderedPos.add(p);
            }
        }

        List<CollectedWordBundle.SenseItem> selected = new ArrayList<>(maxSenses);
        int round = 0;
        while (selected.size() < maxSenses) {
            boolean pickedAny = false;
            for (String pos : orderedPos) {
                List<CollectedWordBundle.SenseItem> list = byPos.get(pos);
                if (round < list.size()) {
                    selected.add(list.get(round));
                    pickedAny = true;
                    if (selected.size() >= maxSenses) break;
                }
            }
            if (!pickedAny) break;
            round++;
        }
        return selected;
    }

    /** API 품사 문자열을 all_study.word_senses CHECK 제약 코드로 변환 */
    private String mapPartOfSpeech(String rawPos) {
        return switch (rawPos.toLowerCase(Locale.ROOT)) {
            case "noun" -> "NOUN";
            case "verb" -> "VERB";
            case "adjective" -> "ADJ";
            case "adverb" -> "ADV";
            case "pronoun" -> "PRON";
            case "preposition" -> "PREP";
            case "conjunction" -> "CONJ";
            case "interjection" -> "INTERJ";
            default -> "OTHER";
        };
    }
}