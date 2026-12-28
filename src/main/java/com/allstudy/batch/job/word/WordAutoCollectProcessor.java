package com.allstudy.batch.job.word;

import com.allstudy.batch.client.DatamuseClient;
import com.allstudy.batch.client.FreeDictionaryClient;
import com.allstudy.batch.common.HashNormalizer;
import com.allstudy.batch.repository.word.processor.WordProcessorRepository;
import com.allstudy.batch.repository.word.processor.WordProcessorRepository.DbSense;
import com.allstudy.batch.repository.word.processor.WordProcessorRepository.DbSenseMatch;
import com.allstudy.batch.repository.word.progress.WordProgressRepository;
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
 * [Job 1 Processor: Free Dictionary 정제 + 굴절형/철자 변이 원형 정규화 + 스킵 이력 기록]
 * 1) lexeme_forms 역추적으로 기등록 활용형 즉시 원형 매핑/스킵
 * 2) 독립 -ing 명사 판별 (구체 명사 정의 2건 이상이면 분사 메타 정의만 제거 후 유지)
 * 3) 굴절형·영/미 철자 변이 원형 후보 대조 (스킵 또는 원형 치환)
 * 4) 동일 주제 내 동일 sense_hash 중복 차단 및 품사 균형(최대 3개) 선별
 * 5) 탈락 시 etl_word_skip_history에 GLOBAL/TOPIC 스킵 이력 무중복 기록
 */
@Slf4j
@Component
@StepScope
public class WordAutoCollectProcessor implements ItemProcessor<DatamuseClient.WordSeed, CollectedWordBundle> {

    private static final int MAX_SENSES = 3;
    private static final List<String> POS_PRIORITY = List.of("VERB", "NOUN", "ADJ", "ADV");

    private static final Pattern GERUND_DEF_PATTERN = Pattern.compile(
            "(?i)^(?:\\([^)]*\\)\\s*)*(?:the\\s+)?(?:act|action|process|activity|state|instance|practice|fact)\\s+of\\b"
    );

    private static final Pattern VARIANT_REF_PATTERN = Pattern.compile(
            "(?i)(?:alternative\\s+(?:spelling|form)|(?:british|uk|us|american|commonwealth)\\s+spelling|"
                    + "plural|(?:simple\\s+)?past\\s+(?:tense\\s+)?(?:and\\s+past\\s+participle\\s+)?|"
                    + "(?:present|past)\\s+participle|third-person\\s+singular[^.]*|"
                    + "(?:comparative|superlative)\\s+form)\\s+of\\s+([a-zA-Z]+)\\b"
    );

    private static final Pattern INFLECTION_META_PATTERN = Pattern.compile(
            "(?i)^(?:\\([^)]*\\)\\s*)*(?:(?:present|past)\\s+participle|plural|simple\\s+past|"
                    + "third-person\\s+singular|alternative\\s+(?:spelling|form))\\s+of\\b"
    );

    private static final Set<String> STOP_WORDS = Set.of(
            "a", "an", "the", "to", "of", "in", "on", "at", "by", "for", "from",
            "with", "into", "or", "and", "as", "is", "be", "that", "which", "one", "who"
    );

    private final FreeDictionaryClient freeDictClient;
    private final ObjectMapper objectMapper;
    private final WordProcessorRepository processorRepository;
    private final WordProgressRepository progressRepository;
    private final String topicCode;

    /** 동일 Step 실행 내 중복 DB/HTTP 조회 방지용 인메모리 캐시 */
    private final Map<String, DictLoadResult> dictCache = new HashMap<>();

    /** 동일 Step 내 이미 출력한 원형 표제어 추적(커밋 전 중복 적재 차단) */
    private final Set<String> emittedInStep = new HashSet<>();

    public WordAutoCollectProcessor(
            FreeDictionaryClient freeDictClient,
            ObjectMapper objectMapper,
            WordProcessorRepository processorRepository,
            WordProgressRepository progressRepository,
            @Value("#{jobParameters['topic']}") String topic) {
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("[입력 필요] topic 파라미터는 필수입니다.");
        }
        this.freeDictClient = freeDictClient;
        this.objectMapper = objectMapper;
        this.processorRepository = processorRepository;
        this.progressRepository = progressRepository;
        this.topicCode = HashNormalizer.normalizeWord(topic);
    }

    private record ParsedEntry(
            String phoneticText,
            String audioUrl,
            String audioLocale,
            Map<String, List<CollectedWordBundle.SenseItem>> byPos,
            Set<String> allSenseKeys
    ) {}

    private record LoadedDict(String rawJson, ParsedEntry parsed) {}

    private record DictLoadResult(LoadedDict dict, String failReason) {
        static DictLoadResult ok(LoadedDict dict) { return new DictLoadResult(dict, null); }
        static DictLoadResult fail(String reason) { return new DictLoadResult(null, reason); }
        boolean isFound() { return dict != null; }
    }

    private enum BaseAction { KEEP_CURRENT, SKIP, REPLACE }

    private record BaseDecision(BaseAction action, CollectedWordBundle replacement, String skipReason, String detailNote) {
        static BaseDecision keep() { return new BaseDecision(BaseAction.KEEP_CURRENT, null, null, null); }
        static BaseDecision skip(String reason, String note) { return new BaseDecision(BaseAction.SKIP, null, reason, note); }
        static BaseDecision replace(CollectedWordBundle bundle) { return new BaseDecision(BaseAction.REPLACE, bundle, null, null); }
    }

    @Override
    public CollectedWordBundle process(DatamuseClient.WordSeed seed) throws Exception {
        String normalized = HashNormalizer.normalizeWord(seed.word());
        if (normalized.isBlank() || emittedInStep.contains(normalized)) {
            return null;
        }

        // 1) 기등록 활용형(lexeme_forms)이면 API 호출 전에 원형 매핑/스킵 처리
        Optional<String> canonicalOpt = processorRepository.findCanonicalHeadwordByForm(normalized);
        if (canonicalOpt.isPresent() && !canonicalOpt.get().equals(normalized)) {
            return resolveRegisteredCanonical(normalized, canonicalOpt.get());
        }

        // 2) 사전 데이터 로드 (캐시 -> DB 스냅샷 -> Free Dictionary API)
        DictLoadResult loadResult = loadDictEntry(normalized);
        if (!loadResult.isFound()) {
            progressRepository.recordGlobalSkip(normalized, loadResult.failReason(), "Free Dictionary lookup failed");
            return null;
        }

        LoadedDict currentDict = loadResult.dict();
        if (currentDict.parsed().byPos().isEmpty()) {
            progressRepository.recordGlobalSkip(normalized, "NO_VALID_SENSE", "No valid definitions parsed");
            return null;
        }

        ParsedEntry parsed = currentDict.parsed();

        // 3) 독립 -ing 명사면 분사 메타 정의만 제거하고 유지 / 아니면 원형 후보 대조
        if (isIndependentIngNoun(normalized, parsed)) {
            parsed = stripInflectionMetaDefinitions(parsed);
            if (parsed.byPos().isEmpty()) {
                progressRepository.recordGlobalSkip(normalized, "NO_VALID_SENSE", "Empty after stripping inflection meta");
                return null;
            }
            log.info("[WordProcessor] 독립 -ing 명사 보호 적용(원형 흡수 제외): {}", normalized);
        } else {
            BaseDecision decision = resolveBaseForm(normalized, seed.frequencyScore(), parsed);
            if (decision.action() == BaseAction.SKIP) {
                progressRepository.recordTopicSkip(topicCode, normalized, decision.skipReason(), decision.detailNote());
                return null;
            }
            if (decision.action() == BaseAction.REPLACE) {
                return decision.replacement();
            }
        }

        // 4) 동일 주제 내 동일 sense_hash 중복 차단
        String dupHeadword = findDuplicateSenseHeadwordInTopic(normalized, parsed);
        if (dupHeadword != null) {
            progressRepository.recordTopicSkip(topicCode, normalized, "INFLECTION_DUP",
                    "duplicate sense_hash with " + dupHeadword);
            return null;
        }

        CollectedWordBundle bundle = finalizeBundle(
                seed.word(), normalized, seed.frequencyScore(), currentDict.rawJson(), parsed);
        if (bundle == null) {
            progressRepository.recordGlobalSkip(normalized, "NO_VALID_SENSE", "No senses selected");
        }
        return bundle;
    }

    /** 기등록 활용형 처리: 현재 주제에 원형이 있으면 스킵, 다른 주제에만 있으면 현재 주제에 매핑 */
    private CollectedWordBundle resolveRegisteredCanonical(String formWord, String canonical) throws Exception {
        if (emittedInStep.contains(canonical) || processorRepository.isActiveInTopic(canonical, topicCode)) {
            log.info("[WordProcessor] lexeme_forms 기등록 활용형 스킵: {} -> {}", formWord, canonical);
            progressRepository.recordTopicSkip(topicCode, formWord, "INFLECTION_DUP", "lexeme_forms -> " + canonical);
            return null;
        }
        DictLoadResult baseResult = loadDictEntry(canonical);
        if (!baseResult.isFound() || baseResult.dict().parsed().byPos().isEmpty()) {
            progressRepository.recordTopicSkip(topicCode, formWord, "NO_VALID_SENSE",
                    "canonical dict unavailable: " + canonical);
            return null;
        }
        log.info("[WordProcessor] lexeme_forms 활용형 -> 타 주제 원형 매핑: {} -> {}", formWord, canonical);
        LoadedDict baseDict = baseResult.dict();
        return finalizeBundle(canonical, canonical, null, baseDict.rawJson(), baseDict.parsed());
    }

    /** 원형 후보를 순서대로 검사해 스킵 / 원형 치환 / 현재 단어 유지 중 하나를 결정 */
    private BaseDecision resolveBaseForm(
            String normalized, BigDecimal frequencyScore, ParsedEntry parsed) throws Exception {
        Set<String> refTargets = extractRefTargets(parsed.byPos(), normalized);
        List<String> baseCandidates = buildOrderedCandidates(normalized, refTargets);

        for (String candidate : baseCandidates) {
            BaseDecision decision = evaluateBaseCandidate(
                    normalized, frequencyScore, parsed, candidate, refTargets.contains(candidate));
            if (decision.action() != BaseAction.KEEP_CURRENT) {
                return decision;
            }
        }
        return BaseDecision.keep();
    }

    /** 단일 원형 후보에 대한 최종 판단 (중복 스킵 / 타 주제 원형 매핑 / 신규 원형 치환 / 유지) */
    private BaseDecision evaluateBaseCandidate(
            String currentWord,
            BigDecimal frequencyScore,
            ParsedEntry currentParsed,
            String baseCandidate,
            boolean isExplicitRef) throws Exception {

        boolean alreadyEmitted = emittedInStep.contains(baseCandidate);
        boolean existsInDb = !alreadyEmitted && processorRepository.existsActiveLexeme(baseCandidate);

        // 1) 이미 Step에서 출력됐거나 DB에 존재하는 원형인 경우
        if (alreadyEmitted || existsInDb) {
            boolean activeInTopic = alreadyEmitted || processorRepository.isActiveInTopic(baseCandidate, topicCode);
            if (!matchesExistingBase(currentParsed, baseCandidate, isExplicitRef)) {
                return BaseDecision.keep();
            }
            if (activeInTopic) {
                log.info("[WordProcessor] 굴절/변이 중복 스킵(현재 주제 기수집 원형): {} -> {}", currentWord, baseCandidate);
                return BaseDecision.skip("INFLECTION_DUP", "active base in topic -> " + baseCandidate);
            }

            DictLoadResult baseResult = loadDictEntry(baseCandidate);
            if (baseResult.isFound() && !baseResult.dict().parsed().byPos().isEmpty()) {
                log.info("[WordProcessor] 굴절/변이 -> 타 주제 기수집 원형 매핑: {} -> {}", currentWord, baseCandidate);
                LoadedDict baseDict = baseResult.dict();
                CollectedWordBundle bundle = finalizeBundle(
                        baseCandidate, baseCandidate, null, baseDict.rawJson(), baseDict.parsed());
                return bundle != null
                        ? BaseDecision.replace(bundle)
                        : BaseDecision.skip("NO_VALID_SENSE", "base has no selectable senses -> " + baseCandidate);
            }
            return BaseDecision.keep();
        }

        // 2) DB에 아직 없는 신규 원형 후보인 경우
        DictLoadResult baseResult = loadDictEntry(baseCandidate);
        if (!baseResult.isFound() || baseResult.dict().parsed().byPos().isEmpty()) {
            return BaseDecision.keep();
        }
        LoadedDict baseDict = baseResult.dict();
        if (isExplicitRef || hasSemanticOverlap(currentParsed, baseDict.parsed())) {
            log.info("[WordProcessor] 굴절/변이 -> 신규 원형 치환 적재: {} -> {}", currentWord, baseCandidate);
            CollectedWordBundle bundle = finalizeBundle(
                    baseCandidate, baseCandidate, frequencyScore, baseDict.rawJson(), baseDict.parsed());
            return bundle != null
                    ? BaseDecision.replace(bundle)
                    : BaseDecision.skip("NO_VALID_SENSE", "replacement has no selectable senses -> " + baseCandidate);
        }
        return BaseDecision.keep();
    }

    /** DB 기저장 의미(1차) -> 사전 전체 의미(2차) 순서로 동일 어휘 여부 대조 */
    private boolean matchesExistingBase(
            ParsedEntry currentParsed, String baseCandidate, boolean isExplicitRef) throws Exception {
        if (isExplicitRef) return true;

        List<DbSense> dbSenses = processorRepository.findActiveSensesByWord(baseCandidate);
        if (hasOverlapWithDbSenses(currentParsed, dbSenses)) {
            return true;
        }
        DictLoadResult baseResult = loadDictEntry(baseCandidate);
        return baseResult.isFound() && hasSemanticOverlap(currentParsed, baseResult.dict().parsed());
    }

    /** 현재 주제 내 다른 표제어와 동일 품사:sense_hash가 겹치면 해당 표제어를 반환 */
    private String findDuplicateSenseHeadwordInTopic(String normalized, ParsedEntry parsed) {
        Set<String> hashes = new HashSet<>();
        parsed.byPos().values().forEach(items -> items.forEach(item -> hashes.add(item.senseHash())));
        if (hashes.isEmpty()) return null;

        List<DbSenseMatch> matches = processorRepository.findActiveSensesByHashesInTopic(normalized, topicCode, hashes);
        for (DbSenseMatch match : matches) {
            if (parsed.allSenseKeys().contains(match.partOfSpeech() + ":" + match.senseHash())) {
                log.info("[WordProcessor] 동일 주제 내 동일 의미 해시 중복 스킵: {} == {} ({})",
                        normalized, match.normalizedHeadword(), match.partOfSpeech());
                return match.normalizedHeadword();
            }
        }
        return null;
    }

    /** 캐시 -> DB 스냅샷 -> Free Dictionary API 순으로 사전 데이터 로드 */
    private DictLoadResult loadDictEntry(String normalizedWord) throws Exception {
        DictLoadResult cached = dictCache.get(normalizedWord);
        if (cached != null) {
            return cached;
        }

        String rawJson = processorRepository.findRawDictSnapshot(normalizedWord).orElse(null);
        if (rawJson == null) {
            Thread.sleep(250); // 무료 API 과호출(429) 방지
            rawJson = freeDictClient.fetchRawEntry(normalizedWord).orElse(null);
        }

        if (rawJson == null) {
            DictLoadResult notFound = DictLoadResult.fail("DICT_404");
            dictCache.put(normalizedWord, notFound);
            return notFound;
        }

        JsonNode root = objectMapper.readTree(rawJson);
        if (!root.isArray() || root.isEmpty()) {
            DictLoadResult invalid = DictLoadResult.fail("INVALID_PAYLOAD");
            dictCache.put(normalizedWord, invalid);
            return invalid;
        }

        DictLoadResult loaded = DictLoadResult.ok(new LoadedDict(rawJson, parseEntry(root)));
        dictCache.put(normalizedWord, loaded);
        return loaded;
    }

    /** Free Dictionary JSON에서 발음기호·오디오·품사별 의미·예문 추출 */
    private ParsedEntry parseEntry(JsonNode root) {
        String phoneticText = "";
        String audioUrl = null;
        String audioLocale = "en-US";

        for (JsonNode entry : root) {
            if (phoneticText.isBlank()) {
                phoneticText = entry.path("phonetic").asString("");
            }
            for (JsonNode p : entry.path("phonetics")) {
                if (phoneticText.isBlank()) {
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
                    if (!seenKeys.add(pos + ":" + senseHash)) continue;

                    byPos.computeIfAbsent(pos, k -> new ArrayList<>())
                            .add(new CollectedWordBundle.SenseItem(
                                    pos, def, senseHash, example.isBlank() ? null : example));
                }
            }
        }
        return new ParsedEntry(phoneticText, audioUrl, audioLocale, byPos, seenKeys);
    }

    /** 단순 동명사/분사 메타 정의를 제외한 구체 명사 정의가 2건 이상이면 독립 -ing 명사로 판별 */
    private boolean isIndependentIngNoun(String normalized, ParsedEntry parsed) {
        if (normalized.length() <= 4 || !normalized.endsWith("ing")) {
            return false;
        }
        long concreteCount = parsed.byPos().getOrDefault("NOUN", List.of()).stream()
                .map(CollectedWordBundle.SenseItem::definitionOrigin)
                .filter(def -> !GERUND_DEF_PATTERN.matcher(def).find())
                .filter(def -> !INFLECTION_META_PATTERN.matcher(def).find())
                .count();
        return concreteCount >= 2;
    }

    /** 독립 -ing 명사에서 "present participle of ..." 같은 메타 정의 제거 */
    private ParsedEntry stripInflectionMetaDefinitions(ParsedEntry parsed) {
        Map<String, List<CollectedWordBundle.SenseItem>> filteredByPos = new LinkedHashMap<>();
        Set<String> filteredKeys = new LinkedHashSet<>();

        parsed.byPos().forEach((pos, items) -> {
            List<CollectedWordBundle.SenseItem> kept = items.stream()
                    .filter(item -> !INFLECTION_META_PATTERN.matcher(item.definitionOrigin()).find())
                    .toList();
            if (!kept.isEmpty()) {
                filteredByPos.put(pos, kept);
                kept.forEach(item -> filteredKeys.add(item.partOfSpeech() + ":" + item.senseHash()));
            }
        });
        return new ParsedEntry(parsed.phoneticText(), parsed.audioUrl(), parsed.audioLocale(), filteredByPos, filteredKeys);
    }

    /** 사전 정의 내 명시적 원형/철자 변이 참조 추출 */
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

    /** 명시적 참조 대상(1순위) + 접미사/영·미 철자 후보(2순위) 조합 */
    private List<String> buildOrderedCandidates(String normalized, Set<String> refTargets) {
        Set<String> ordered = new LinkedHashSet<>(refTargets);
        ordered.addAll(generateBaseCandidates(normalized));
        ordered.remove(normalized);
        return new ArrayList<>(ordered);
    }

    /** 영어 굴절 접미사 및 영/미 철자 변이 기반 원형 후보 생성 */
    private List<String> generateBaseCandidates(String word) {
        int len = word.length();
        if (len <= 3) return List.of();

        Set<String> candidates = new LinkedHashSet<>();

        if (len > 4 && (word.endsWith("ies") || word.endsWith("ied") || word.endsWith("ier"))) {
            candidates.add(word.substring(0, len - 3) + "y");
        }
        if (len > 5 && word.endsWith("iest")) {
            candidates.add(word.substring(0, len - 4) + "y");
        }

        if (len > 4 && word.endsWith("es")) {
            candidates.add(word.substring(0, len - 2));
            candidates.add(word.substring(0, len - 1));
        } else if (word.endsWith("s") && !word.endsWith("ss") && !word.endsWith("us") && !word.endsWith("is")) {
            candidates.add(word.substring(0, len - 1));
        }

        if (len > 4 && word.endsWith("ing")) addStemVariants(candidates, word.substring(0, len - 3));
        if (len > 4 && word.endsWith("ed"))  addStemVariants(candidates, word.substring(0, len - 2));
        if (len > 4 && word.endsWith("er"))  addStemVariants(candidates, word.substring(0, len - 2));
        if (len > 5 && word.endsWith("est")) addStemVariants(candidates, word.substring(0, len - 3));

        if (len > 4 && word.endsWith("our")) candidates.add(word.substring(0, len - 3) + "or");
        if (len > 4 && word.endsWith("ise")) candidates.add(word.substring(0, len - 3) + "ize");

        candidates.removeIf(c -> c.length() < 2 || c.equals(word));
        return new ArrayList<>(candidates);
    }

    /** 어간 원형, 중복 자음 축약(plann -> plan), 끝 e 복원(mak -> make) 후보 추가 */
    private void addStemVariants(Set<String> candidates, String stem) {
        candidates.add(stem);
        if (stem.length() >= 3 && stem.charAt(stem.length() - 1) == stem.charAt(stem.length() - 2)) {
            candidates.add(stem.substring(0, stem.length() - 1));
        }
        candidates.add(stem + "e");
    }

    private boolean hasOverlapWithDbSenses(ParsedEntry current, List<DbSense> dbSenses) {
        for (DbSense db : dbSenses) {
            if (current.allSenseKeys().contains(db.partOfSpeech() + ":" + db.senseHash())) {
                return true;
            }
            for (CollectedWordBundle.SenseItem item : current.byPos().getOrDefault(db.partOfSpeech(), List.of())) {
                if (isSimilarDefinition(item.definitionOrigin(), db.definitionOrigin())) {
                    return true;
                }
            }
        }
        return false;
    }

    private boolean hasSemanticOverlap(ParsedEntry a, ParsedEntry b) {
        if (a.allSenseKeys().stream().anyMatch(b.allSenseKeys()::contains)) {
            return true;
        }
        for (Map.Entry<String, List<CollectedWordBundle.SenseItem>> entry : a.byPos().entrySet()) {
            List<CollectedWordBundle.SenseItem> bItems = b.byPos().getOrDefault(entry.getKey(), List.of());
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

    /** 두 영영 정의의 Jaccard 유사도(>= 0.75) 비교 */
    private boolean isSimilarDefinition(String defA, String defB) {
        if (defA == null || defB == null) return false;
        Set<String> tokensA = tokenizeDefinition(defA);
        Set<String> tokensB = tokenizeDefinition(defB);
        if (tokensA.size() < 3 || tokensB.size() < 3) return false;

        long intersection = tokensA.stream().filter(tokensB::contains).count();
        long union = tokensA.size() + tokensB.size() - intersection;
        return union > 0 && ((double) intersection / union) >= 0.75;
    }

    private Set<String> tokenizeDefinition(String definition) {
        Set<String> tokens = new HashSet<>();
        for (String token : definition.toLowerCase(Locale.ROOT).split("[^a-z]+")) {
            if (token.length() >= 2 && !STOP_WORDS.contains(token)) {
                tokens.add(token);
            }
        }
        return tokens;
    }

    /** 품사 균형 선별 후 최종 번들 생성 */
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

    /** 예문 보유 정의 우선 정렬 후 VERB->NOUN->ADJ->ADV 순 라운드 로빈으로 최대 maxSenses건 선별 */
    private List<CollectedWordBundle.SenseItem> selectBalancedSenses(
            Map<String, List<CollectedWordBundle.SenseItem>> byPos, int maxSenses) {
        Map<String, List<CollectedWordBundle.SenseItem>> sortedCopy = new LinkedHashMap<>();
        byPos.forEach((pos, list) -> {
            List<CollectedWordBundle.SenseItem> copy = new ArrayList<>(list);
            copy.sort(Comparator.comparing(s -> s.exampleSentence() == null));
            sortedCopy.put(pos, copy);
        });

        List<String> orderedPos = new ArrayList<>();
        POS_PRIORITY.stream().filter(sortedCopy::containsKey).forEach(orderedPos::add);
        sortedCopy.keySet().stream().filter(p -> !orderedPos.contains(p)).forEach(orderedPos::add);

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