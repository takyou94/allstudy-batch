package com.allstudy.batch.repository.translation.writer;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * [translationFillJob Writer 및 Step 0 초기화 전담 Repository]
 * - all_batch DB: etl_source_registry에 GEMINI_API 출처 자동 보장
 * - all_study DB: sense_translations·sentence_translations UPSERT (is_verified = TRUE 보호)
 */
@Repository
public class TranslationWriterRepository {

    private final JdbcClient studyJdbc;
    private final JdbcClient batchJdbc;
    private final String geminiUrl;

    public TranslationWriterRepository(
            @Qualifier("studyJdbcClient") JdbcClient studyJdbc,
            @Qualifier("batchJdbcClient") JdbcClient batchJdbc,
            @Value("${app.external-api.gemini-url}") String geminiUrl) {
        this.studyJdbc = studyJdbc;
        this.batchJdbc = batchJdbc;
        this.geminiUrl = geminiUrl;
    }

    /** [all_batch] etl_source_registry에 GEMINI_API 출처 정보 자동 등록 */
    public int upsertGeminiSourceRegistry() {
        return batchJdbc.sql("""
                INSERT INTO etl_source_registry (
                    source_code, source_name, base_url, license_policy, is_enabled
                ) VALUES (
                    'GEMINI_API', 'Google Gemini API', :geminiUrl, 'GOOGLE_AI_TERMS', TRUE
                )
                ON CONFLICT (source_code) DO NOTHING
                """)
                .param("geminiUrl", geminiUrl)
                .update();
    }

    /** [all_study] 단어 의미 번역(gloss_text, usage_note) UPSERT — 수동 검수본(is_verified=TRUE) 덮어쓰기 차단 */
    public int upsertSenseTranslation(
            Long senseId, String targetLang, String glossText, String usageNote, String sourceCode) {
        return studyJdbc.sql("""
                INSERT INTO sense_translations (
                    sense_id, target_lang_code, gloss_text, usage_note,
                    source_code, is_verified, is_active
                ) VALUES (
                    :senseId, :targetLang, :glossText, :usageNote,
                    :sourceCode, FALSE, TRUE
                )
                ON CONFLICT (sense_id, target_lang_code) DO UPDATE SET
                    gloss_text  = EXCLUDED.gloss_text,
                    usage_note  = EXCLUDED.usage_note,
                    source_code = EXCLUDED.source_code,
                    is_active   = TRUE,
                    updated_at  = NOW()
                WHERE sense_translations.is_verified = FALSE
                """)
                .param("senseId", senseId)
                .param("targetLang", targetLang)
                .param("glossText", glossText)
                .param("usageNote", usageNote)
                .param("sourceCode", sourceCode)
                .update();
    }

    /** [all_study] 예문 번역(translated_text) UPSERT — 수동 검수본(is_verified=TRUE) 덮어쓰기 차단 */
    public int upsertSentenceTranslation(
            Long sentenceId, String targetLang, String translatedText, String sourceCode) {
        return studyJdbc.sql("""
                INSERT INTO sentence_translations (
                    sentence_id, target_lang_code, translated_text,
                    source_code, is_verified, is_active
                ) VALUES (
                    :sentenceId, :targetLang, :translatedText,
                    :sourceCode, FALSE, TRUE
                )
                ON CONFLICT (sentence_id, target_lang_code) DO UPDATE SET
                    translated_text = EXCLUDED.translated_text,
                    source_code     = EXCLUDED.source_code,
                    is_active       = TRUE,
                    updated_at      = NOW()
                WHERE sentence_translations.is_verified = FALSE
                """)
                .param("sentenceId", sentenceId)
                .param("targetLang", targetLang)
                .param("translatedText", translatedText)
                .param("sourceCode", sourceCode)
                .update();
    }
}