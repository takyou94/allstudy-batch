package com.allstudy.batch.job.translation;

/**
 * [translationFillJob 공용 DTO 및 상수 모음]
 * - Step 간 429 한도 초과 공유 키, 출처 코드, Reader/Processor/Writer 전달용 record 정의
 */
public final class TranslationModels {

    private TranslationModels() {}

    /** Step 간 429 한도 초과 상태를 공유하기 위한 JobExecutionContext 키 */
    public static final String QUOTA_EXHAUSTED_KEY = "geminiQuotaExhausted";

    /** 번역 출처 코드 (etl_source_registry 및 번역 테이블 source_code 공통) */
    public static final String SOURCE_CODE = "GEMINI_API";

    /** Step 1 입력: 미번역 의미 + 연결된 대표 예문(있을 경우) */
    public record SenseTarget(
            Long senseId,
            String headword,
            String partOfSpeech,
            String topicCode,
            String definitionOrigin,
            Long primarySentenceId,
            String primaryExample
    ) {}

    /** Step 1 출력: 검증을 통과한 의미 번역 + 대표 예문 번역 */
    public record SenseTranslationResult(
            Long senseId,
            String targetLang,
            String glossText,
            String usageNote,
            Long primarySentenceId,
            String exampleTranslatedText
    ) {}

    /** Step 2 입력: Step 1 이후에도 번역이 비어 있는 잔여 예문 */
    public record SentenceTarget(
            Long sentenceId,
            String content,
            String headword,
            String partOfSpeech,
            String definitionOrigin
    ) {}

    /** Step 2 출력: 검증을 통과한 예문 번역 */
    public record SentenceTranslationResult(
            Long sentenceId,
            String targetLang,
            String translatedText
    ) {}
}