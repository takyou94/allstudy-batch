package com.allstudy.batch.job.word;

import com.allstudy.batch.client.DatamuseClient;
import com.allstudy.batch.client.FreeDictionaryClient;
import com.allstudy.batch.common.HashNormalizer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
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
 * - 실사용 예문이 포함된 의미를 대표(1순위)로 끌어올려 최대 3개 핵심 의미만 선별
 * - 사전에 없거나 유효 의미가 없으면 null 반환(Spring Batch 필터링)
 */
@Slf4j
@Component
@StepScope
public class WordAutoCollectProcessor implements ItemProcessor<DatamuseClient.WordSeed, CollectedWordBundle> {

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

        // 1) 대표 IPA 발음기호 및 원어민 MP3 오디오 URL 추출 (미국 발음 우선)
        JsonNode entry = root.get(0);
        String phoneticText = entry.path("phonetic").asString("");
        String audioUrl = null;
        String audioLocale = "en-US";

        for (JsonNode p : entry.path("phonetics")) {
            if (phoneticText.isBlank() && !p.path("text").asString("").isBlank()) {
                phoneticText = p.path("text").asString("");
            }
            String candidate = HashNormalizer.normalizeUrl(p.path("audio").asString(""));
            if (candidate != null) {
                audioUrl = candidate;
                audioLocale = candidate.contains("-uk.") ? "en-GB" : "en-US";
                if (candidate.contains("-us.")) break;
            }
        }

        // 2) 품사별 영영 정의 및 실사용 예문(example) 추출
        List<CollectedWordBundle.SenseItem> candidates = new ArrayList<>();
        for (JsonNode m : entry.path("meanings")) {
            String pos = mapPartOfSpeech(m.path("partOfSpeech").asString(""));
            for (JsonNode d : m.path("definitions")) {
                String def = d.path("definition").asString("").trim();
                String example = d.path("example").asString("").trim();
                if (!def.isBlank()) {
                    candidates.add(new CollectedWordBundle.SenseItem(
                            pos,
                            def,
                            HashNormalizer.senseHash(def),
                            example.isBlank() ? null : example
                    ));
                }
            }
        }
        if (candidates.isEmpty()) return null;

        // 3) 예문이 존재하는 뜻을 우선 정렬하여 상위 3건만 선택
        List<CollectedWordBundle.SenseItem> senses = candidates.stream()
                .sorted(Comparator.comparing(s -> s.exampleSentence() == null))
                .limit(3)
                .toList();

        long exampleCount = senses.stream().filter(s -> s.exampleSentence() != null).count();
        log.info("[WordProcessor] 정제 완료: {} (의미 {}건, 예문 {}건, 오디오={})",
                normalized, senses.size(), exampleCount, audioUrl != null);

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