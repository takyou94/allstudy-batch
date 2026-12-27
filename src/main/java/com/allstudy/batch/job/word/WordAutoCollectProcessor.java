package com.allstudy.batch.job.word;

import com.allstudy.batch.client.DatamuseClient;
import com.allstudy.batch.client.FreeDictionaryClient;
import com.allstudy.batch.common.HashNormalizer;
import com.allstudy.batch.repository.word.processor.WordProcessorRepository;
import com.allstudy.batch.repository.word.processor.WordProcessorRepository.DbSense;
import com.allstudy.batch.repository.word.processor.WordProcessorRepository.DbSenseMatch;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.infrastructure.item.ItemProcessor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * [Job 1 Processor: Free Dictionary 정제 + 굴절형/철자 변이 원형 정규화]
 * - 1차: all_study.lexeme_forms 역추적으로 기등록 활용형 즉시 원형 매핑/스킵
 * - 2차: 독립 -ing 명사 화이트리스트·구체 명사 보호(메타 분사 정의 제거)
 * - 3차: 명시적 변이/굴절 참조 + 접미사·영/미 철자 후보 추론 + 스냅샷/DB/사전 의미 교차 대조
 * - 4차: 동일 주제 내 동일 sense_hash 중복 차단 및 품사 균형(최대 3개) 선별
 */
@Slf4j
@Component
@StepScope
public class WordAutoCollectProcessor implements ItemProcessor<DatamuseClient.WordSeed, CollectedWordBundle> {

    private static final int MAX_SENSES = 3;
    private static final List<String> POS_PRIORITY = List.of("VERB", "NOUN", "ADJ", "ADV");

    /** 여행·일상 주제에서 원형 동사보다 독립 표제어 가치가 큰 핵심 -ing 명사 보호 목록 (Reader 공유) */
    static final Set<String> PRESERVED_ING_NOUNS = Set.of(
            "boarding", "booking", "building", "camping", "dining",
            "feeling", "hiking", "landing", "lodging", "meeting",
            "parking", "seating", "shopping", "sightseeing", "ticketing",
            "training", "wedding"
    );

    /** 단순 동명사 행위 정의("The act of ...") 판별 패턴 */
    private static final Pattern GERUND_DEF_PATTERN = Pattern.compile(
            "(?i)^(?:\\([^)]*\\)\\s*)*(?:the\\s+)?(?:act|action|process|activity|state|instance|practice|fact)\\s+of\\b"
    );

    /** 사전 정의 내 명시적 철자 변이·굴절 참조("Alternative spelling of X", "plural of X" 등) 추출 패턴 */
    private static final Pattern VARIANT_REF_PATTERN = Pattern.compile(
            "(?i)(?:alternative\\s+(?:spelling|form)|(?:british|uk|us|american|commonwealth)\\s+spelling|"
                    + "plural|(?:simple\\s+)?past\\s+(?:tense\\s+)?(?:and\\s+past\\s+participle\\s+)?|"
                    + "(?:present|past)\\s+participle|third-person\\s+singular[^.]*|"
                    + "(?:comparative|superlative)\\s+form)\\s+of\\s+([a-zA-Z]+)\\b"
    );

    /** 독립 -ing 명사 보호 시 제거할 분사·굴절 메타 정의 패턴 */
    private static final Pattern INFLECTION_META_PATTERN = Pattern.compile(
            "(?i)^(?:\\([^)]*\\)\\s*)*(?:(?:present|past)\\s+participle|plural|simple\\s+past|"
                    + "third-person\\s+singular|alternative\\s+(?:spelling|form))\\s+of\\b"
    );

    /** 정의 유사도 계산 시 제외할 영어 기능어(불용어) */
    private static final Set<String> STOP_WORDS = Set.of(
            "a", "an", "the", "to", "of", "in", "on", "at", "by", "for", "from",
            "with", "into", "or", "and", "as", "is", "be", "that", "which", "one", "who"
    );

    private final FreeDictionaryClient freeDictClient;
    private final ObjectMapper objectMapper;
    private final WordProcessorRepository processorRepository;
    private final String topicCode;

    /** 동일 Step 실행 내 중복 DB/HTTP 조회 방지용 인메모리 캐시 */
    private final Map<String, Optional<LoadedDict>> dictCache = new HashMap<>();

    /** 동일 Chunk/Step 내 이미 출력한 원형 표제어 추적(커밋 전 중복 적재 차단) */
    private final Set<String> emittedInStep = new HashSet<>();

    /** 외부 API 클라이언트, ObjectMapper, Processor 전용 Repository, topic 파라미터 주입 */
    public WordAutoCollectProcessor(
            FreeDictionaryClient freeDictClient,
            ObjectMapper objectMapper,
            WordProcessorRepository processorRepository,
            @Value("#{jobParameters['topic'] ?: 'travel'}") String topicCode) {
        this.freeDictClient = freeDictClient;
        this.objectMapper = objectMapper;
        this.processorRepository = processorRepository;
        this.topicCode = HashNormalizer.normalizeWord(topicCode);
    }

    /** 파싱된 사전 항목(발음·오디오·품사별 의미·키 집합) 내부 전달 레코드 */
    private record ParsedEntry(
            String phoneticText,
            String audioUrl,
            String audioLocale,
            Map<String, List<CollectedWordBundle.SenseItem>> byPos,
            Set<String> allSenseKeys
    ) {}

    /** 원본 JSON과 파싱 결과를 함께 캐싱하기 위한 내부 레코드 */
    private record LoadedDict(String rawJson, ParsedEntry parsed) {}

    /** 시드 단어 1건을 정제·원형 정규화하여 CollectedWordBundle 반환 (중복·부적합 시 null로 필터링) */
    @Override
    public CollectedWordBundle process(DatamuseClient.WordSeed seed) throws Exception {
        String normalized = HashNormalizer.normalizeWord(seed.word());
        if (normalized.isBlank() || emittedInStep.contains(normalized)) {
            return null;
        }

        // 1) lexeme_forms 선제 역추적: 기등록 활용형이면 API 호출 전에 원형으로 매핑/스킵
        if (!PRESERVED_ING_NOUNS.contains(normalized)) {
            Optional<String> canonicalOpt = processorRepository.findCanonicalHeadwordByForm(normalized);
            if (canonicalOpt.isPresent()) {
                String canonical = canonicalOpt.get();
                if (!canonical.equals(normalized)) {
                    return resolveRegisteredCanonical(normalized, canonical);
                }
            }
        }

        // 2) 현재 단어의 사전 데이터 로드 (인메모리 캐시 -> raw_payload_snapshot -> Free Dictionary API)
        LoadedDict currentDict = loadDictEntry(normalized);
        if (currentDict == null) return null;

        ParsedEntry parsed = currentDict.parsed();
        if (parsed.byPos().isEmpty()) return null;

        // 3) 독립 -ing 명사 보호 판별 (원형 동사로 흡수하지 않고 분사 메타 정의만 제거)
        boolean preserveAsIndependentIng = isIndependentIngNoun(normalized, parsed);
        if (preserveAsIndependentIng) {
            parsed = stripInflectionMetaDefinitions(parsed);
            if (parsed.byPos().isEmpty()) return null;
            log.info("[WordProcessor] 독립 -ing 명사 보호 적용(원형 흡수 제외): {}", normalized);
        }

        // 4) 굴절형/영·미 철자 변이 원형 후보 추론 및 교차 대조
        if (!preserveAsIndependentIng) {
            Set<String> refTargets = extractRefTargets(parsed.byPos(), normalized);
            List<String> baseCandidates = buildOrderedCandidates(normalized, refTargets);

            for (String baseCandidate : baseCandidates) {
                CollectedWordBundle resolved = tryResolveBaseCandidate(
                        normalized, seed.frequencyScore(), parsed, baseCandidate, refTargets.contains(baseCandidate));
                if (resolved != null) {
                    return resolved;
                }
                if (wasSkippedAsDuplicate(normalized, parsed, baseCandidate, refTargets.contains(baseCandidate))) {
                    return null;
                }
            }
        }

        // 5) 동일 주제 내 동일 sense_hash 중복 최종 차단 (불규칙 변이·철자 이형 안전망)
        if (isDuplicateSenseInTopic(normalized, parsed)) {
            return null;
        }

        return finalizeBundle(seed.word(), normalized, seed.frequencyScore(), currentDict.rawJson(), parsed);
    }

    /** lexeme_forms로 확인된 기등록 원형 처리: 현재 주제 기수집 시 스킵, 타 주제만 존재 시 현재 주제 매핑 */
    private CollectedWordBundle resolveRegisteredCanonical(String formWord, String canonical) throws Exception {
        if (emittedInStep.contains(canonical) || processorRepository.isActiveInTopic(canonical, topicCode)) {
            log.info("[WordProcessor] lexeme_forms 기등록 활용형 스킵(현재 주제 원형 존재): {} -> {}", formWord, canonical);
            return null;
        }
        LoadedDict baseDict = loadDictEntry(canonical);
        if (baseDict == null || baseDict.parsed().byPos().isEmpty()) {
            return null;
        }
        log.info("[WordProcessor] lexeme_forms 활용형 -> 타 주제 원형 매핑: {} -> {}", formWord, canonical);
        return finalizeBundle(canonical, canonical, null, baseDict.rawJson(), baseDict.parsed());
    }

    /** 원형 후보가 신규 적재 또는 타 주제 매핑 대상이면 원형 번들을 반환하고, 해당 없으면 null 반환 */
    private CollectedWordBundle tryResolveBaseCandidate(
            String currentWord,
            BigDecimal frequencyScore,
            ParsedEntry currentParsed,
            String baseCandidate,
            boolean isExplicitRef) throws Exception {

        boolean existsInDb = processorRepository.existsActiveLexeme(baseCandidate);
        boolean alreadyEmitted = emittedInStep.contains(baseCandidate);

        if (alreadyEmitted || existsInDb) {
            // 현재 주제에 이미 있거나 이번 Step에서 이미 출력됐으면 치환 적재 불필요 (스킵 여부는 별도 판별)
            if (alreadyEmitted || processorRepository.isActiveInTopic(baseCandidate, topicCode)) {
                return null;
            }
            if (matchesExistingBase(currentParsed, baseCandidate, isExplicitRef)) {
                LoadedDict baseDict = loadDictEntry(baseCandidate);
                if (baseDict != null && !baseDict.parsed().byPos().isEmpty()) {
                    log.info("[WordProcessor] 굴절/변이 -> 타 주제 기수집 원형 매핑: {} -> {}", currentWord, baseCandidate);
                    return finalizeBundle(baseCandidate, baseCandidate, null, baseDict.rawJson(), baseDict.parsed());
                }
            }
            return null;
        }

        // DB에 원형이 아직 없는 경우: 원형 사전을 조회해 의미가 겹치면 원형으로 치환 적재
        LoadedDict baseDict = loadDictEntry(baseCandidate);
        if (baseDict == null || baseDict.parsed().byPos().isEmpty()) {
            return null;
        }
        if (isExplicitRef || hasSemanticOverlap(currentParsed, baseDict.parsed())) {
            log.info("[WordProcessor] 굴절/변이 -> 신규 원형 치환 적재: {} -> {}", currentWord, baseCandidate);
            return finalizeBundle(baseCandidate, baseCandidate, frequencyScore, baseDict.rawJson(), baseDict.parsed());
        }
        return null;
    }

    /** 원형 후보가 현재 주제(또는 동일 Step)에 이미 존재하며 현재 단어와 의미가 겹치면 중복 스킵 판정 */
    private boolean wasSkippedAsDuplicate(
            String currentWord, ParsedEntry currentParsed, String baseCandidate, boolean isExplicitRef) throws Exception {
        boolean alreadyEmitted = emittedInStep.contains(baseCandidate);
        boolean activeInTopic = !alreadyEmitted
                && processorRepository.existsActiveLexeme(baseCandidate)
                && processorRepository.isActiveInTopic(baseCandidate, topicCode);

        if (!alreadyEmitted && !activeInTopic) {
            return false;
        }
        if (matchesExistingBase(currentParsed, baseCandidate, isExplicitRef)) {
            log.info("[WordProcessor] 굴절/변이 중복 스킵(현재 주제 기수집 원형): {} -> {}", currentWord, baseCandidate);
            return true;
        }
        return false;
    }

    /** DB 저장 의미와 1차 대조 후, 미적중 시 스냅샷/사전 전체 의미로 2차 대조하여 동일 어휘 여부 판정 */
    private boolean matchesExistingBase(
            ParsedEntry currentParsed, String baseCandidate, boolean isExplicitRef) throws Exception {
        if (isExplicitRef) return true;

        List<DbSense> dbSenses = processorRepository.findActiveSensesByWord(baseCandidate);
        if (hasOverlapWithDbSenses(currentParsed, dbSenses)) {
            return true;
        }

        LoadedDict baseDict = loadDictEntry(baseCandidate);
        return baseDict != null && hasSemanticOverlap(currentParsed, baseDict.parsed());
    }

    /** 현재 주제 내 다른 표제어와 동일 sense_hash를 공유하는지 검사하여 중복 적재 차단 */
    private boolean isDuplicateSenseInTopic(String normalized, ParsedEntry parsed) {
        Set<String> hashes = new HashSet<>();
        for (List<CollectedWordBundle.SenseItem> items : parsed.byPos().values()) {
            for (CollectedWordBundle.SenseItem item : items) {
                hashes.add(item.senseHash());
            }
        }
        if (hashes.isEmpty()) return false;

        List<DbSenseMatch> matches = processorRepository.findActiveSensesByHashesInTopic(normalized, topicCode, hashes);
        for (DbSenseMatch match : matches) {
            String key = match.partOfSpeech() + ":" + match.senseHash();
            if (parsed.allSenseKeys().contains(key)) {
                log.info("[WordProcessor] 동일 주제 내 동일 의미 해시 중복 스킵: {} == {} ({})",
                        normalized, match.normalizedHeadword(), match.partOfSpeech());
                return true;
            }
        }
        return false;
    }

    /** 인메모리 캐시 -> raw_payload_snapshot -> Free Dictionary API 순으로 사전 JSON 로드 및 파싱 */
    private LoadedDict loadDictEntry(String normalizedWord) throws Exception {
        Optional<LoadedDict> cached = dictCache.get(normalizedWord);
        if (cached != null) {
            return cached.orElse(null);
        }

        String rawJson = processorRepository.findRawDictSnapshot(normalizedWord).orElse(null);
        if (rawJson == null) {
            Thread.sleep(250); // 외부 무료 API 과호출(429) 방지 딜레이
            rawJson = freeDictClient.fetchRawEntry(normalizedWord).orElse(null);
        }

        if (rawJson == null) {
            dictCache.put(normalizedWord, Optional.empty());
            return null;
        }

        JsonNode root = objectMapper.readTree(rawJson);
        if (!root.isArray() || root.isEmpty()) {
            dictCache.put(normalizedWord, Optional.empty());
            return null;
        }

        LoadedDict loaded = new LoadedDict(rawJson, parseEntry(root));
        dictCache.put(normalizedWord, Optional.of(loaded));
        return loaded;
    }

    /** Free Dictionary JSON 배열 전체를 순회해 발음기호·오디오 URL·품사별 의미·예문 추출 */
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

    /** 독립 -ing 명사 보호 대상 여부 판별 (화이트리스트 또는 비동명사 구체 명사 정의 2건 이상) */
    private boolean isIndependentIngNoun(String normalized, ParsedEntry parsed) {
        if (normalized.length() <= 4 || !normalized.endsWith("ing")) {
            return false;
        }
        if (PRESERVED_ING_NOUNS.contains(normalized)) {
            return true;
        }
        List<CollectedWordBundle.SenseItem> nounSenses = parsed.byPos().getOrDefault("NOUN", List.of());
        long concreteCount = nounSenses.stream()
                .map(CollectedWordBundle.SenseItem::definitionOrigin)
                .filter(def -> !GERUND_DEF_PATTERN.matcher(def).find())
                .filter(def -> !INFLECTION_META_PATTERN.matcher(def).find())
                .count();
        return concreteCount >= 2;
    }

    /** 독립 -ing 명사 보호 시 "present participle of ..." 같은 분사 메타 정의를 제거한 ParsedEntry 생성 */
    private ParsedEntry stripInflectionMetaDefinitions(ParsedEntry parsed) {
        Map<String, List<CollectedWordBundle.SenseItem>> filteredByPos = new LinkedHashMap<>();
        Set<String> filteredKeys = new LinkedHashSet<>();

        for (Map.Entry<String, List<CollectedWordBundle.SenseItem>> entry : parsed.byPos().entrySet()) {
            List<CollectedWordBundle.SenseItem> kept = new ArrayList<>();
            for (CollectedWordBundle.SenseItem item : entry.getValue()) {
                if (INFLECTION_META_PATTERN.matcher(item.definitionOrigin()).find()) {
                    continue;
                }
                kept.add(item);
                filteredKeys.add(item.partOfSpeech() + ":" + item.senseHash());
            }
            if (!kept.isEmpty()) {
                filteredByPos.put(entry.getKey(), kept);
            }
        }
        return new ParsedEntry(parsed.phoneticText(), parsed.audioUrl(), parsed.audioLocale(), filteredByPos, filteredKeys);
    }

    /** 사전 정의에서 명시적으로 참조하는 원형/미국식 철자 대상 추출 */
    private Set<String> extractRefTargets(
            Map<String, List<CollectedWordBundle.SenseItem>> byPos, String selfWord) {
        Set<String> targets = new LinkedHashSet<>();
        for (List<CollectedWordBundle.SenseItem> items : byPos.values()) {
            for (CollectedWordBundle.SenseItem item : items) {
                Matcher m = VARIANT_REF_PATTERN.matcher(item.definitionOrigin());
                if (m.find()) {
                    String target = HashNormalizer.normalizeWord(m.group(1));
                    if (target.length() >= 2 && !target.equals(selfWord)) {
                        targets.add(target);
                    }
                }
            }
        }
        return targets;
    }

    /** 명시적 참조 대상(1순위) + 접미사·영/미 철자 변이 후보(2순위)를 중복 없이 정렬해 반환 */
    private List<String> buildOrderedCandidates(String normalized, Set<String> refTargets) {
        Set<String> ordered = new LinkedHashSet<>(refTargets);
        ordered.addAll(generateBaseCandidates(normalized));
        ordered.remove(normalized);
        return new ArrayList<>(ordered);
    }

    /** 영어 굴절 접미사 및 영/미 철자 변이(-lling/-lled, -our/-ise 등) 기반 원형 후보 생성 */
    private List<String> generateBaseCandidates(String word) {
        int len = word.length();
        if (len <= 3) return List.of();

        Set<String> candidates = new LinkedHashSet<>();
        if (len > 4 && word.endsWith("ies")) {
            candidates.add(word.substring(0, len - 3) + "y");
        }
        if (len > 4 && word.endsWith("ied")) {
            candidates.add(word.substring(0, len - 3) + "y");
        }
        if (len > 4 && word.endsWith("ier")) {
            candidates.add(word.substring(0, len - 3) + "y");
        }
        if (len > 5 && word.endsWith("iest")) {
            candidates.add(word.substring(0, len - 4) + "y");
        }
        if (len > 4 && word.endsWith("es")) {
            candidates.add(word.substring(0, len - 2));
            candidates.add(word.substring(0, len - 1));
        }
        if (word.endsWith("s")
                && !word.endsWith("ss")
                && !word.endsWith("us")
                && !word.endsWith("is")
                && !word.endsWith("es")) {
            candidates.add(word.substring(0, len - 1));
        }
        if (len > 4 && word.endsWith("ing")) {
            String stem = word.substring(0, len - 3);
            candidates.add(stem);
            addDoubleConsonantTrim(candidates, stem);
            candidates.add(stem + "e");
        }
        if (len > 4 && word.endsWith("ed")) {
            String stem = word.substring(0, len - 2);
            candidates.add(stem);
            addDoubleConsonantTrim(candidates, stem);
            candidates.add(stem + "e");
        }
        if (len > 4 && word.endsWith("er")) {
            String stem = word.substring(0, len - 2);
            candidates.add(stem);
            addDoubleConsonantTrim(candidates, stem);
            candidates.add(stem + "e");
        }
        if (len > 5 && word.endsWith("est")) {
            String stem = word.substring(0, len - 3);
            candidates.add(stem);
            addDoubleConsonantTrim(candidates, stem);
            candidates.add(stem + "e");
        }
        // 영/미 철자 변이 보정 (colour -> color, organise -> organize)
        if (len > 4 && word.endsWith("our")) {
            candidates.add(word.substring(0, len - 3) + "or");
        }
        if (len > 4 && word.endsWith("ise")) {
            candidates.add(word.substring(0, len - 3) + "ize");
        }

        candidates.removeIf(c -> c.length() < 2 || c.equals(word));
        return new ArrayList<>(candidates);
    }

    /** 중복 자음 어간(travell -> travel, plann -> plan, fitt -> fit) 끝 자음 1개 제거 후보 추가 */
    private void addDoubleConsonantTrim(Set<String> candidates, String stem) {
        if (stem.length() >= 3 && stem.charAt(stem.length() - 1) == stem.charAt(stem.length() - 2)) {
            candidates.add(stem.substring(0, stem.length() - 1));
        }
    }

    /** DB 기저장 의미 목록과 현재 파싱 의미의 해시 일치 또는 정의 유사도 중첩 여부 판정 */
    private boolean hasOverlapWithDbSenses(ParsedEntry current, List<DbSense> dbSenses) {
        for (DbSense db : dbSenses) {
            if (current.allSenseKeys().contains(db.partOfSpeech() + ":" + db.senseHash())) {
                return true;
            }
            List<CollectedWordBundle.SenseItem> samePosItems = current.byPos().getOrDefault(db.partOfSpeech(), List.of());
            for (CollectedWordBundle.SenseItem item : samePosItems) {
                if (isSimilarDefinition(item.definitionOrigin(), db.definitionOrigin())) {
                    return true;
                }
            }
        }
        return false;
    }

    /** 두 사전 파싱 결과 간 품사:해시 일치 또는 동일 품사 내 정의 유사도 중첩 여부 판정 */
    private boolean hasSemanticOverlap(ParsedEntry a, ParsedEntry b) {
        if (a.allSenseKeys().stream().anyMatch(b.allSenseKeys()::contains)) {
            return true;
        }
        for (Map.Entry<String, List<CollectedWordBundle.SenseItem>> entry : a.byPos().entrySet()) {
            List<CollectedWordBundle.SenseItem> bItems = b.byPos().get(entry.getKey());
            if (bItems == null || bItems.isEmpty()) continue;

            for (CollectedWordBundle.SenseItem aItem : entry.getValue()) {
                for (CollectedWordBundle.SenseItem bItem : bItems) {
                    if (isSimilarDefinition(aItem.definitionOrigin(), bItem.definitionOrigin())) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    /** 두 영영 정의의 핵심 토큰 집합 Jaccard 유사도(>= 0.75)로 미세 구두점·표현 차이까지 동일 의미 판정 */
    private boolean isSimilarDefinition(String defA, String defB) {
        if (defA == null || defB == null) return false;
        Set<String> tokensA = tokenizeDefinition(defA);
        Set<String> tokensB = tokenizeDefinition(defB);
        if (tokensA.size() < 3 || tokensB.size() < 3) return false;

        long intersection = tokensA.stream().filter(tokensB::contains).count();
        long union = tokensA.size() + tokensB.size() - intersection;
        return union > 0 && ((double) intersection / union) >= 0.75;
    }

    /** 영영 정의에서 구두점·불용어를 제거한 소문자 내용어 토큰 집합 추출 */
    private Set<String> tokenizeDefinition(String definition) {
        Set<String> tokens = new HashSet<>();
        for (String token : definition.toLowerCase(Locale.ROOT).split("[^a-z]+")) {
            if (token.length() >= 2 && !STOP_WORDS.contains(token)) {
                tokens.add(token);
            }
        }
        return tokens;
    }

    /** 품사 균형 선별 및 이번 Step 출력 기록(emittedInStep) 후 최종 CollectedWordBundle 생성 */
    private CollectedWordBundle finalizeBundle(
            String headword,
            String normalizedHeadword,
            BigDecimal frequencyScore,
            String rawJson,
            ParsedEntry parsed) {
        List<CollectedWordBundle.SenseItem> selected = selectBalancedSenses(parsed.byPos(), MAX_SENSES);
        if (selected.isEmpty()) return null;

        emittedInStep.add(normalizedHeadword);
        long exampleCount = selected.stream().filter(s -> s.exampleSentence() != null).count();
        log.info("[WordProcessor] 정제 완료: {} (의미 {}건, 예문 {}건, 오디오={})",
                normalizedHeadword, selected.size(), exampleCount, parsed.audioUrl() != null);

        return new CollectedWordBundle(
                topicCode,
                headword,
                normalizedHeadword,
                frequencyScore,
                rawJson,
                HashNormalizer.sha256(rawJson),
                parsed.phoneticText().isBlank() ? null : parsed.phoneticText(),
                parsed.audioUrl(),
                parsed.audioLocale(),
                selected
        );
    }

    /** 품사별 예문 보유 정의를 우선 정렬한 뒤 VERB->NOUN->ADJ->ADV 순 라운드 로빈으로 최대 maxSenses건 선별 */
    private List<CollectedWordBundle.SenseItem> selectBalancedSenses(
            Map<String, List<CollectedWordBundle.SenseItem>> byPos, int maxSenses) {
        Map<String, List<CollectedWordBundle.SenseItem>> sortedCopy = new LinkedHashMap<>();
        byPos.forEach((pos, list) -> {
            List<CollectedWordBundle.SenseItem> copy = new ArrayList<>(list);
            copy.sort(Comparator.comparing(s -> s.exampleSentence() == null));
            sortedCopy.put(pos, copy);
        });

        List<String> orderedPos = new ArrayList<>();
        for (String p : POS_PRIORITY) {
            if (sortedCopy.containsKey(p)) orderedPos.add(p);
        }
        for (String p : sortedCopy.keySet()) {
            if (!orderedPos.contains(p)) orderedPos.add(p);
        }

        List<CollectedWordBundle.SenseItem> selected = new ArrayList<>(maxSenses);
        int round = 0;
        while (selected.size() < maxSenses) {
            boolean pickedAny = false;
            for (String pos : orderedPos) {
                List<CollectedWordBundle.SenseItem> list = sortedCopy.get(pos);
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

    /** Free Dictionary 품사 문자열을 all_study.word_senses CHECK 제약 코드로 변환 */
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