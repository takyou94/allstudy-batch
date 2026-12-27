package com.allstudy.batch.job.word;

import com.allstudy.batch.client.DatamuseClient;
import com.allstudy.batch.client.FreeDictionaryClient;
import com.allstudy.batch.common.HashNormalizer;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.infrastructure.item.ItemProcessor;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * [Job 1 Processor: Free Dictionary API 호출 및 학습 데이터 정제]
 * - 전체 entry 순회로 IPA 발음기호·원어민 MP3·품사별 의미·예문 추출
 * - 굴절형(복수·분사·과거형·비교급)은 DB/사전 sense_hash 교차 대조로 원형 치환 또는 중복 스킵
 * - 품사 간 라운드 로빈으로 최대 3개 핵심 의미 균형 선별
 */
@Slf4j
@Component
@StepScope
public class WordAutoCollectProcessor implements ItemProcessor<DatamuseClient.WordSeed, CollectedWordBundle> {

    private static final int MAX_SENSES = 3;
    private static final List<String> POS_PRIORITY = List.of("VERB", "NOUN", "ADJ", "ADV");

    private final FreeDictionaryClient freeDictClient;
    private final ObjectMapper objectMapper;
    private final JdbcClient studyJdbc;
    private final String topicCode;

    public WordAutoCollectProcessor(
            FreeDictionaryClient freeDictClient,
            ObjectMapper objectMapper,
            @Qualifier("studyJdbcClient") JdbcClient studyJdbc,
            @Value("#{jobParameters['topic'] ?: 'travel'}") String topicCode) {
        this.freeDictClient = freeDictClient;
        this.objectMapper = objectMapper;
        this.studyJdbc = studyJdbc;
        this.topicCode = HashNormalizer.normalizeWord(topicCode);
    }

    private record ParsedEntry(
            String phoneticText,
            String audioUrl,
            String audioLocale,
            Map<String, List<CollectedWordBundle.SenseItem>> byPos,
            Set<String> allSenseKeys
    ) {}

    @Override
    public CollectedWordBundle process(DatamuseClient.WordSeed seed) throws Exception {
        Thread.sleep(250);

        String normalized = HashNormalizer.normalizeWord(seed.word());
        String rawJson = freeDictClient.fetchRawEntry(normalized).orElse(null);
        if (rawJson == null) return null;

        JsonNode root = objectMapper.readTree(rawJson);
        if (!root.isArray() || root.isEmpty()) return null;

        ParsedEntry parsed = parseEntry(root);
        if (parsed.byPos().isEmpty()) return null;

        // 굴절형 후보가 있으면 원형 중복 여부를 검사해 스킵 또는 원형으로 치환
        for (String baseCandidate : generateBaseCandidates(normalized)) {
            if (existsActiveLexeme(baseCandidate)) {
                Set<String> dbSenseKeys = loadDbSenseKeys(baseCandidate);
                if (hasOverlap(parsed.allSenseKeys(), dbSenseKeys)) {
                    if (isActiveInTopic(baseCandidate, topicCode)) {
                        log.info("[WordProcessor] 굴절 중복 건너뜀(현재 주제 기수집 원형): {} -> {}",
                                normalized, baseCandidate);
                        return null;
                    }
                    // 다른 주제에만 존재하는 원형: 원형 기준으로 번들을 반환해 sense_topics만 추가 매핑
                    Thread.sleep(250);
                    String baseRawJson = freeDictClient.fetchRawEntry(baseCandidate).orElse(null);
                    if (baseRawJson != null) {
                        JsonNode baseRoot = objectMapper.readTree(baseRawJson);
                        if (baseRoot.isArray() && !baseRoot.isEmpty()) {
                            ParsedEntry baseParsed = parseEntry(baseRoot);
                            if (!baseParsed.byPos().isEmpty()) {
                                log.info("[WordProcessor] 굴절형 -> 타 주제 기수집 원형 매핑: {} -> {}",
                                        normalized, baseCandidate);
                                return buildBundle(baseCandidate, null, baseRawJson, baseParsed);
                            }
                        }
                    }
                    return null;
                }
            } else {
                // DB에 없는 원형 후보라도 사전에 존재하고 sense_hash가 겹치면 원형으로 치환 적재
                Thread.sleep(250);
                String baseRawJson = freeDictClient.fetchRawEntry(baseCandidate).orElse(null);
                if (baseRawJson == null) continue;

                JsonNode baseRoot = objectMapper.readTree(baseRawJson);
                if (!baseRoot.isArray() || baseRoot.isEmpty()) continue;

                ParsedEntry baseParsed = parseEntry(baseRoot);
                if (!baseParsed.byPos().isEmpty()
                        && hasOverlap(parsed.allSenseKeys(), baseParsed.allSenseKeys())) {
                    log.info("[WordProcessor] 굴절형 -> 원형 치환 적재: {} -> {}", normalized, baseCandidate);
                    return buildBundle(baseCandidate, seed.frequencyScore(), baseRawJson, baseParsed);
                }
            }
        }

        return buildBundle(normalized, seed.frequencyScore(), rawJson, parsed);
    }

    private CollectedWordBundle buildBundle(
            String word, BigDecimal frequencyScore, String rawJson, ParsedEntry parsed) {
        List<CollectedWordBundle.SenseItem> senses = selectBalancedSenses(parsed.byPos(), MAX_SENSES);
        long exampleCount = senses.stream().filter(s -> s.exampleSentence() != null).count();
        log.info("[WordProcessor] 정제 완료: {} (의미 {}건, 예문 {}건, 오디오={})",
                word, senses.size(), exampleCount, parsed.audioUrl() != null);

        return new CollectedWordBundle(
                topicCode,
                word,
                word,
                frequencyScore,
                rawJson,
                HashNormalizer.sha256(rawJson),
                parsed.phoneticText().isBlank() ? null : parsed.phoneticText(),
                parsed.audioUrl(),
                parsed.audioLocale(),
                senses
        );
    }

    private ParsedEntry parseEntry(JsonNode root) {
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
                if (audioUrl == null || !audioUrl.contains("-us.")) {
                    String candidate = HashNormalizer.normalizeUrl(p.path("audio").asString(""));
                    if (candidate != null) {
                        audioUrl = candidate;
                        audioLocale = candidate.contains("-uk.") ? "en-GB" : "en-US";
                    }
                }
            }
        }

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
                    String key = pos + ":" + senseHash;
                    if (!seenKeys.add(key)) continue;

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
        return new ParsedEntry(phoneticText, audioUrl, audioLocale, byPos, seenKeys);
    }

    /** 영어 굴절 접미사 기반 원형 후보 생성 */
    private List<String> generateBaseCandidates(String word) {
        int len = word.length();
        if (len <= 3) return List.of();

        Set<String> candidates = new LinkedHashSet<>();
        if (len > 4 && word.endsWith("ies")) {
            candidates.add(word.substring(0, len - 3) + "y");      // agencies -> agency
        }
        if (len > 4 && word.endsWith("ied")) {
            candidates.add(word.substring(0, len - 3) + "y");      // carried -> carry
        }
        if (len > 4 && word.endsWith("ier")) {
            candidates.add(word.substring(0, len - 3) + "y");      // easier -> easy
        }
        if (len > 4 && word.endsWith("es")) {
            candidates.add(word.substring(0, len - 2));            // buses -> bus
            candidates.add(word.substring(0, len - 1));            // adventures -> adventure, expenses -> expense
        }
        if (word.endsWith("s")
                && !word.endsWith("ss")
                && !word.endsWith("us")
                && !word.endsWith("is")
                && !word.endsWith("es")) {
            candidates.add(word.substring(0, len - 1));            // hotels -> hotel, tickets -> ticket
        }
        if (len > 4 && word.endsWith("ing")) {
            String stem = word.substring(0, len - 3);
            candidates.add(stem);                                  // touring -> tour, flying -> fly
            addDoubleConsonantTrim(candidates, stem);              // planning -> plan
            candidates.add(stem + "e");                            // driving -> drive, lodging -> lodge
        }
        if (len > 4 && word.endsWith("ed")) {
            String stem = word.substring(0, len - 2);
            candidates.add(stem);                                  // booked -> book
            addDoubleConsonantTrim(candidates, stem);              // fitted -> fit
            candidates.add(stem + "e");                            // lived -> live
        }
        if (len > 4 && word.endsWith("er")) {
            String stem = word.substring(0, len - 2);
            candidates.add(stem);                                  // faster -> fast
            addDoubleConsonantTrim(candidates, stem);              // bigger -> big
            candidates.add(stem + "e");                            // larger -> large
        }

        candidates.removeIf(c -> c.length() < 2 || c.equals(word));
        return new ArrayList<>(candidates);
    }

    private void addDoubleConsonantTrim(Set<String> candidates, String stem) {
        if (stem.length() >= 3 && stem.charAt(stem.length() - 1) == stem.charAt(stem.length() - 2)) {
            candidates.add(stem.substring(0, stem.length() - 1));
        }
    }

    private boolean hasOverlap(Set<String> a, Set<String> b) {
        return a.stream().anyMatch(b::contains);
    }

    private boolean existsActiveLexeme(String normalizedWord) {
        return Boolean.TRUE.equals(studyJdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM lexemes
                    WHERE lang_code = 'en'
                      AND normalized_headword = :word
                      AND lemma_type = 'WORD'
                      AND record_status = 'ACTIVE'
                )
                """)
                .param("word", normalizedWord)
                .query(Boolean.class)
                .single());
    }

    private boolean isActiveInTopic(String normalizedWord, String topicCode) {
        return Boolean.TRUE.equals(studyJdbc.sql("""
                SELECT EXISTS (
                    SELECT 1
                    FROM lexemes l
                    JOIN word_senses ws ON ws.lexeme_id = l.lexeme_id AND ws.record_status = 'ACTIVE'
                    JOIN sense_topics st ON st.sense_id = ws.sense_id AND st.is_active = TRUE
                    JOIN topics t ON t.topic_id = st.topic_id AND t.record_status = 'ACTIVE'
                    WHERE l.lang_code = 'en'
                      AND l.normalized_headword = :word
                      AND l.lemma_type = 'WORD'
                      AND l.record_status = 'ACTIVE'
                      AND t.topic_code = :topicCode
                )
                """)
                .param("word", normalizedWord)
                .param("topicCode", topicCode)
                .query(Boolean.class)
                .single());
    }

    private Set<String> loadDbSenseKeys(String normalizedWord) {
        List<String> keys = studyJdbc.sql("""
                SELECT ws.part_of_speech || ':' || ws.sense_hash
                FROM word_senses ws
                JOIN lexemes l ON l.lexeme_id = ws.lexeme_id
                WHERE l.lang_code = 'en'
                  AND l.normalized_headword = :word
                  AND l.lemma_type = 'WORD'
                  AND l.record_status = 'ACTIVE'
                  AND ws.record_status = 'ACTIVE'
                """)
                .param("word", normalizedWord)
                .query(String.class)
                .list();
        return new HashSet<>(keys);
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
            if (byPos.containsKey(p)) orderedPos.add(p);
        }
        for (String p : byPos.keySet()) {
            if (!orderedPos.contains(p)) orderedPos.add(p);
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