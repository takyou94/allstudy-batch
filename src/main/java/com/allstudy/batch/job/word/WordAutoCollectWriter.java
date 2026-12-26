package com.allstudy.batch.job.word;

import com.allstudy.batch.common.HashNormalizer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.infrastructure.item.Chunk;
import org.springframework.batch.infrastructure.item.ItemWriter;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/**
 * [Job 1 Writer: Multi-DB 무중복 UPSERT]
 * - all_batch: 원본 JSONB 스냅샷 보관(raw_payload_snapshot)
 * - all_study: lexemes -> media_assets(AUDIO) -> lexeme_pronunciations -> word_senses -> sense_topics -> sentences/sense_sentences 적재
 * - 모든 쿼리가 ON CONFLICT 기반이므로 동일 Job을 반복 실행해도 중복 레코드가 발생하지 않음
 */
@Slf4j
@Component
public class WordAutoCollectWriter implements ItemWriter<CollectedWordBundle> {

    private final JdbcClient batchJdbc;
    private final JdbcClient studyJdbc;

    public WordAutoCollectWriter(
            @Qualifier("batchJdbcClient") JdbcClient batchJdbc,
            @Qualifier("studyJdbcClient") JdbcClient studyJdbc) {
        this.batchJdbc = batchJdbc;
        this.studyJdbc = studyJdbc;
    }

    @Override
    public void write(Chunk<? extends CollectedWordBundle> chunk) {
        for (CollectedWordBundle item : chunk) {
            // 1) all_batch에 원본 API 응답 스냅샷 보관
            saveRawSnapshot(item);

            // 2) 주제 ID 조회 (Step 0에서 자동 생성 보장)
            Long topicId = studyJdbc.sql("SELECT topic_id FROM topics WHERE topic_code = :code")
                    .param("code", item.topicCode())
                    .query(Long.class)
                    .single();

            // 3) 어휘 표제어(lexemes) UPSERT
            Long lexemeId = studyJdbc.sql("""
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
                    .param("headword", item.headword())
                    .param("norm", item.normalizedHeadword())
                    .param("freq", item.frequencyScore())
                    .query(Long.class)
                    .single();

            // 4) 원어민 MP3 오디오 자산(media_assets) 및 발음(lexeme_pronunciations) UPSERT
            Long audioMediaId = upsertAudioMedia(item);

            if (item.phoneticText() != null || audioMediaId != null) {
                // 단어당 대표 발음 1건 Partial Unique 충돌 방지용 확인
                boolean hasPrimaryPron = studyJdbc.sql("""
                        SELECT EXISTS (
                            SELECT 1 FROM lexeme_pronunciations
                            WHERE lexeme_id = :lexemeId AND is_primary = TRUE AND is_active = TRUE
                        )
                        """).param("lexemeId", lexemeId).query(Boolean.class).single();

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
                        .param("locale", item.audioLocale())
                        .param("phonetic", item.phoneticText() != null ? item.phoneticText() : "")
                        .param("audioMediaId", audioMediaId)
                        .param("isPrimary", !hasPrimaryPron)
                        .update();
            }

            // 5) 개별 의미(word_senses), 주제 연결(sense_topics), 예문 적재
            int order = 1;
            for (CollectedWordBundle.SenseItem sense : item.senses()) {
                // 단어당 대표 의미 1건 Partial Unique 충돌 방지용 확인
                boolean hasPrimarySense = studyJdbc.sql("""
                        SELECT EXISTS (
                            SELECT 1 FROM word_senses
                            WHERE lexeme_id = :lexemeId AND is_primary = TRUE AND record_status = 'ACTIVE'
                        )
                        """).param("lexemeId", lexemeId).query(Boolean.class).single();

                Long senseId = studyJdbc.sql("""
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
                        .param("pos", sense.partOfSpeech())
                        .param("hash", sense.senseHash())
                        .param("ord", order)
                        .param("def", sense.definitionOrigin())
                        .param("isPrimary", !hasPrimarySense)
                        .query(Long.class)
                        .single();

                // 의미 <-> 주제 매핑(sense_topics) UPSERT
                boolean hasPrimaryTopic = studyJdbc.sql("""
                        SELECT EXISTS (
                            SELECT 1 FROM sense_topics
                            WHERE sense_id = :senseId AND is_primary = TRUE AND is_active = TRUE
                        )
                        """).param("senseId", senseId).query(Boolean.class).single();

                studyJdbc.sql("""
                        INSERT INTO sense_topics (sense_id, topic_id, is_primary, is_active)
                        VALUES (:senseId, :topicId, :isPrimary, TRUE)
                        ON CONFLICT (sense_id, topic_id) DO UPDATE SET
                            is_active  = TRUE,
                            updated_at = NOW()
                        """)
                        .param("senseId", senseId)
                        .param("topicId", topicId)
                        .param("isPrimary", !hasPrimaryTopic)
                        .update();

                // 예문이 존재할 경우 실사용 영문 예문 및 활용형 매핑 적재
                if (sense.exampleSentence() != null && !sense.exampleSentence().isBlank()) {
                    upsertExampleSentence(senseId, item.headword(), sense.exampleSentence());
                }

                order++;
            }

            log.info("[Writer] 단어·발음·예문 적재 완료: {} (lexemeId={})",
                    item.normalizedHeadword(), lexemeId);
        }
    }

    /** 실사용 영문 예문(sentences) 및 하이라이트 활용형 매핑(sense_sentences) UPSERT */
    private void upsertExampleSentence(Long senseId, String headword, String exampleContent) {
        String contentHash = HashNormalizer.sentenceHash(exampleContent);
        short wordCount = HashNormalizer.countWords(exampleContent);
        String matchedForm = HashNormalizer.findMatchedForm(exampleContent, headword);

        Long sentenceId = studyJdbc.sql("""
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
                .param("content", exampleContent)
                .param("contentHash", contentHash)
                .param("wordCount", wordCount)
                .query(Long.class)
                .single();

        boolean hasPrimaryExample = studyJdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM sense_sentences
                    WHERE sense_id = :senseId AND is_primary = TRUE AND is_active = TRUE
                )
                """).param("senseId", senseId).query(Boolean.class).single();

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
                .param("isPrimary", !hasPrimaryExample)
                .update();
    }

    /** all_batch.raw_payload_snapshot에 Free Dictionary 원본 응답 JSONB 보관 */
    private void saveRawSnapshot(CollectedWordBundle item) {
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
                .param("extKey", item.normalizedHeadword())
                .param("topic", item.topicCode())
                .param("payload", item.rawJson())
                .param("hash", item.rawJsonHash())
                .update();
    }

    /** all_study.media_assets에 원어민 MP3 오디오 URL 무중복 등록 후 media_id 반환 */
    private Long upsertAudioMedia(CollectedWordBundle item) {
        if (item.audioUrl() == null) return null;
        String urlHash = HashNormalizer.sha256(item.audioUrl());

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
                .param("url", item.audioUrl())
                .param("urlHash", urlHash)
                .param("locale", item.audioLocale())
                .update();

        return studyJdbc.sql("SELECT media_id FROM media_assets WHERE asset_url_hash = :urlHash")
                .param("urlHash", urlHash)
                .query(Long.class)
                .single();
    }
}