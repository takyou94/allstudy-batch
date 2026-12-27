package com.allstudy.batch.repository.word.writer;

import java.math.BigDecimal;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * [Job 1 Writer 전담 Repository]
 * - all_batch DB: Free Dictionary 원본 스냅샷 저장 및 Unsplash 이미지 수집 큐 등록
 * - all_study DB: 표제어, 오디오, 발음, 의미, 주제 매핑, 영문 예문 무중복 UPSERT
 */
@Repository
public class WordWriterRepository {

    private final JdbcClient studyJdbc;
    private final JdbcClient batchJdbc;

    /** all_study / all_batch 전용 JdbcClient 주입 */
    public WordWriterRepository(
            @Qualifier("studyJdbcClient") JdbcClient studyJdbc,
            @Qualifier("batchJdbcClient") JdbcClient batchJdbc) {
        this.studyJdbc = studyJdbc;
        this.batchJdbc = batchJdbc;
    }

    /** [all_batch] Free Dictionary 원본 JSON 스냅샷 저장 및 PROCESSED 갱신 */
    public void upsertRawDictSnapshot(
            String normalizedHeadword, String topicCode, String payloadJson, String payloadHash) {
        batchJdbc.sql("""
                INSERT INTO raw_payload_snapshot (
                    source_code, domain_type, lang_code, external_key, topic_code,
                    payload, payload_hash, process_status, processed_at
                ) VALUES (
                    'FREE_DICT', 'WORD_DICT', 'en', :extKey, :topic,
                    CAST(:payload AS jsonb), :hash, 'PROCESSED', NOW()
                )
                ON CONFLICT (source_code, domain_type, lang_code, external_key) DO UPDATE SET
                    payload        = EXCLUDED.payload,
                    payload_hash   = EXCLUDED.payload_hash,
                    process_status = 'PROCESSED',
                    processed_at   = NOW(),
                    updated_at     = NOW()
                """)
                .param("extKey", normalizedHeadword)
                .param("topic", topicCode)
                .param("payload", payloadJson)
                .param("hash", payloadHash)
                .update();
    }

    /** [all_batch] 대표 의미에 대한 Unsplash 이미지 수집 작업 큐 등록 (중복 무시) */
    public void enqueueUnsplashImageTask(String topicCode, String requestKey, String requestParamsJson) {
        batchJdbc.sql("""
                INSERT INTO etl_collect_queue (
                    source_code, domain_type, lang_code, topic_code,
                    request_key, request_params, priority, collect_status
                ) VALUES (
                    'UNSPLASH', 'IMAGE', 'en', :topicCode,
                    :requestKey, CAST(:params AS jsonb), 100, 'READY'
                )
                ON CONFLICT (source_code, domain_type, lang_code, request_key) DO NOTHING
                """)
                .param("topicCode", topicCode)
                .param("requestKey", requestKey)
                .param("params", requestParamsJson)
                .update();
    }

    /** [all_study] topic_code에 해당하는 topic_id 조회 */
    public Long findTopicIdByCode(String topicCode) {
        return studyJdbc.sql("SELECT topic_id FROM topics WHERE topic_code = :code")
                .param("code", topicCode)
                .query(Long.class)
                .single();
    }

    /** [all_study] 표제어(lexemes) UPSERT 후 lexeme_id 반환 */
    public Long upsertLexeme(String headword, String normalizedHeadword, BigDecimal frequencyScore) {
        return studyJdbc.sql("""
                INSERT INTO lexemes (
                    lang_code, headword, normalized_headword, lemma_type,
                    frequency_score, quality_score, verification_status, record_status, created_by, updated_by
                ) VALUES (
                    'en', :headword, :norm, 'WORD',
                    :freq, 80, 'RULE_PASSED', 'ACTIVE', 'wordAutoCollectJob', 'wordAutoCollectJob'
                )
                ON CONFLICT (lang_code, normalized_headword, lemma_type) DO UPDATE SET
                    frequency_score = COALESCE(EXCLUDED.frequency_score, lexemes.frequency_score),
                    updated_at      = NOW(),
                    updated_by      = 'wordAutoCollectJob'
                RETURNING lexeme_id
                """)
                .param("headword", headword)
                .param("norm", normalizedHeadword)
                .param("freq", frequencyScore)
                .query(Long.class)
                .single();
    }

    /** [all_study] 원어민 MP3 오디오 자산(media_assets) 적재 후 media_id 반환 */
    public Long upsertAudioMedia(String audioUrl, String urlHash, String audioLocale) {
        studyJdbc.sql("""
                INSERT INTO media_assets (
                    media_type, storage_type, asset_url, asset_url_hash,
                    locale_code, voice_type, mime_type, source_code, external_id,
                    playback_status, record_status
                ) VALUES (
                    'AUDIO', 'EXTERNAL_URL', :url, :urlHash,
                    :locale, 'HUMAN_NATIVE', 'audio/mpeg', 'FREE_DICT', :urlHash,
                    'VALID', 'ACTIVE'
                )
                ON CONFLICT DO NOTHING
                """)
                .param("url", audioUrl)
                .param("urlHash", urlHash)
                .param("locale", audioLocale)
                .update();

        return studyJdbc.sql("SELECT media_id FROM media_assets WHERE asset_url_hash = :urlHash")
                .param("urlHash", urlHash)
                .query(Long.class)
                .single();
    }

    /** [all_study] 발음기호·오디오(lexeme_pronunciations) UPSERT (대표 발음 자동 지정) */
    public void upsertPronunciation(Long lexemeId, String locale, String phoneticText, Long audioMediaId) {
        boolean hasPrimary = Boolean.TRUE.equals(studyJdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM lexeme_pronunciations
                    WHERE lexeme_id = :lexemeId AND is_primary = TRUE AND is_active = TRUE
                )
                """).param("lexemeId", lexemeId).query(Boolean.class).single());

        studyJdbc.sql("""
                INSERT INTO lexeme_pronunciations (
                    lexeme_id, locale_code, phonetic_system, phonetic_text,
                    audio_media_id, source_code, is_primary, is_active
                ) VALUES (
                    :lexemeId, :locale, 'IPA', :phonetic,
                    :audioMediaId, 'FREE_DICT', :isPrimary, TRUE
                )
                ON CONFLICT (lexeme_id, locale_code, phonetic_system, phonetic_text) DO UPDATE SET
                    audio_media_id = COALESCE(EXCLUDED.audio_media_id, lexeme_pronunciations.audio_media_id),
                    updated_at     = NOW()
                """)
                .param("lexemeId", lexemeId)
                .param("locale", locale)
                .param("phonetic", phoneticText != null ? phoneticText : "")
                .param("audioMediaId", audioMediaId)
                .param("isPrimary", !hasPrimary)
                .update();
    }

    /** [all_study] 개별 의미(word_senses) UPSERT 후 sense_id 반환 (대표 의미 자동 지정) */
    public Long upsertWordSense(
            Long lexemeId, String partOfSpeech, String senseHash, int displayOrder, String definitionOrigin) {
        boolean hasPrimary = Boolean.TRUE.equals(studyJdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM word_senses
                    WHERE lexeme_id = :lexemeId AND is_primary = TRUE AND record_status = 'ACTIVE'
                )
                """).param("lexemeId", lexemeId).query(Boolean.class).single());

        return studyJdbc.sql("""
                INSERT INTO word_senses (
                    lexeme_id, part_of_speech, sense_hash, display_order,
                    definition_origin, is_primary, record_status, created_by, updated_by
                ) VALUES (
                    :lexemeId, :pos, :hash, :ord,
                    :def, :isPrimary, 'ACTIVE', 'wordAutoCollectJob', 'wordAutoCollectJob'
                )
                ON CONFLICT (lexeme_id, part_of_speech, sense_hash) DO UPDATE SET
                    updated_at = NOW(),
                    updated_by = 'wordAutoCollectJob'
                RETURNING sense_id
                """)
                .param("lexemeId", lexemeId)
                .param("pos", partOfSpeech)
                .param("hash", senseHash)
                .param("ord", displayOrder)
                .param("def", definitionOrigin)
                .param("isPrimary", !hasPrimary)
                .query(Long.class)
                .single();
    }

    /** [all_study] 의미 ↔ 주제(sense_topics) 매핑 UPSERT (대표 주제 자동 지정) */
    public void upsertSenseTopic(Long senseId, Long topicId) {
        boolean hasPrimary = Boolean.TRUE.equals(studyJdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM sense_topics
                    WHERE sense_id = :senseId AND is_primary = TRUE AND is_active = TRUE
                )
                """).param("senseId", senseId).query(Boolean.class).single());

        studyJdbc.sql("""
                INSERT INTO sense_topics (sense_id, topic_id, is_primary, is_active)
                VALUES (:senseId, :topicId, :isPrimary, TRUE)
                ON CONFLICT (sense_id, topic_id) DO UPDATE SET
                    is_active  = TRUE,
                    updated_at = NOW()
                """)
                .param("senseId", senseId)
                .param("topicId", topicId)
                .param("isPrimary", !hasPrimary)
                .update();
    }

    /** [all_study] 영문 실사용 예문(sentences) UPSERT 후 sentence_id 반환 */
    public Long upsertExampleSentence(String content, String contentHash, short wordCount) {
        return studyJdbc.sql("""
                INSERT INTO sentences (
                    lang_code, sentence_type, register, content, content_hash, word_count,
                    tts_locale, quality_score, verification_status, record_status, created_by, updated_by
                ) VALUES (
                    'en', 'EXAMPLE', 'NEUTRAL', :content, :contentHash, :wordCount,
                    'en-US', 80, 'RULE_PASSED', 'ACTIVE', 'wordAutoCollectJob', 'wordAutoCollectJob'
                )
                ON CONFLICT (lang_code, content_hash) DO UPDATE SET
                    updated_at = NOW(),
                    updated_by = 'wordAutoCollectJob'
                RETURNING sentence_id
                """)
                .param("content", content)
                .param("contentHash", contentHash)
                .param("wordCount", wordCount)
                .query(Long.class)
                .single();
    }

    /** [all_study] 의미 ↔ 예문(sense_sentences) 매핑 UPSERT (대표 예문 자동 지정) */
    public void upsertSenseSentence(Long senseId, Long sentenceId, String matchedForm) {
        boolean hasPrimary = Boolean.TRUE.equals(studyJdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM sense_sentences
                    WHERE sense_id = :senseId AND is_primary = TRUE AND is_active = TRUE
                )
                """).param("senseId", senseId).query(Boolean.class).single());

        studyJdbc.sql("""
                INSERT INTO sense_sentences (
                    sense_id, sentence_id, matched_form, is_primary, display_order, is_active
                ) VALUES (
                    :senseId, :sentenceId, :matchedForm, :isPrimary, 1, TRUE
                )
                ON CONFLICT (sense_id, sentence_id) DO UPDATE SET
                    matched_form = COALESCE(EXCLUDED.matched_form, sense_sentences.matched_form),
                    is_active    = TRUE,
                    updated_at   = NOW()
                """)
                .param("senseId", senseId)
                .param("sentenceId", sentenceId)
                .param("matchedForm", matchedForm)
                .param("isPrimary", !hasPrimary)
                .update();
    }
}