package com.allstudy.batch.repository.word.progress;

import com.allstudy.batch.common.HashNormalizer;
import java.sql.Types;
import java.util.List;
import java.util.Optional;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * [수집 스킵 이력 및 주제별 수집·번역 현황판 전담 Repository]
 * - all_batch DB: etl_word_skip_history 무중복 기록 + etl_topic_progress 상태/통계 관리
 * - all_study DB: 실제 적재 단어·의미·예문·미번역 건수 집계
 */
@Repository
public class WordProgressRepository {

    private static final int MAX_DETAIL_NOTE_LEN = 200;

    private final JdbcClient studyJdbc;
    private final JdbcClient batchJdbc;

    public WordProgressRepository(
            @Qualifier("studyJdbcClient") JdbcClient studyJdbc,
            @Qualifier("batchJdbcClient") JdbcClient batchJdbc) {
        this.studyJdbc = studyJdbc;
        this.batchJdbc = batchJdbc;
    }

    /** etl_topic_progress 단건 조회 DTO */
    public record TopicProgress(
            String topicCode,
            Integer targetWordCount,
            String collectStatus,
            int collectedWordCount,
            int remainingCandidateCount,
            String translateStatus
    ) {}

    /** all_study 실데이터 집계 DTO */
    public record StudyTopicStats(
            int wordCount,
            int senseCount,
            int exampleCount,
            int untranslatedSenses,
            int untranslatedExamples
    ) {}

    /**
     * [all_batch] 전 주제 공통(GLOBAL, topic_code='*') 스킵 무중복 기록
     * - 동일 단어의 기존 TOPIC 행을 제거해 GLOBAL/TOPIC 이중 적재 차단
     */
    public void recordGlobalSkip(String rawWord, String skipReason, String detailNote) {
        String word = safeNormalize(rawWord);
        if (word.isEmpty()) return;
        String safeNote = truncate(detailNote, MAX_DETAIL_NOTE_LEN);

        batchJdbc.sql("""
                DELETE FROM etl_word_skip_history
                WHERE source_code = 'FREE_DICT'
                  AND lang_code = 'en'
                  AND scope_type = 'TOPIC'
                  AND word = :word
                """)
                .param("word", word)
                .update();

        batchJdbc.sql("""
                INSERT INTO etl_word_skip_history (
                    source_code, lang_code, scope_type, topic_code, word,
                    skip_reason, detail_note, hit_count
                ) VALUES (
                    'FREE_DICT', 'en', 'GLOBAL', '*', :word,
                    :reason, :note, 1
                )
                ON CONFLICT (source_code, lang_code, scope_type, topic_code, word) DO UPDATE SET
                    skip_reason = EXCLUDED.skip_reason,
                    detail_note = COALESCE(EXCLUDED.detail_note, etl_word_skip_history.detail_note),
                    hit_count   = etl_word_skip_history.hit_count + 1,
                    updated_at  = NOW()
                """)
                .param("word", word)
                .param("reason", skipReason)
                .param("note", safeNote, Types.VARCHAR)
                .update();
    }

    /**
     * [all_batch] 특정 주제 한정(TOPIC) 스킵 무중복 기록
     * - 이미 GLOBAL 행이 존재하면 TOPIC 행을 추가하지 않음
     */
    public void recordTopicSkip(String rawTopicCode, String rawWord, String skipReason, String detailNote) {
        String topicCode = safeNormalize(rawTopicCode);
        String word = safeNormalize(rawWord);
        if (topicCode.isEmpty() || "*".equals(topicCode) || word.isEmpty()) return;
        String safeNote = truncate(detailNote, MAX_DETAIL_NOTE_LEN);

        batchJdbc.sql("""
                INSERT INTO etl_word_skip_history (
                    source_code, lang_code, scope_type, topic_code, word,
                    skip_reason, detail_note, hit_count
                )
                SELECT
                    'FREE_DICT',
                    'en',
                    'TOPIC',
                    CAST(:topicCode AS VARCHAR),
                    CAST(:word AS VARCHAR),
                    CAST(:reason AS VARCHAR),
                    CAST(:note AS VARCHAR),
                    1
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM etl_word_skip_history
                    WHERE source_code = 'FREE_DICT'
                      AND lang_code = 'en'
                      AND scope_type = 'GLOBAL'
                      AND topic_code = '*'
                      AND word = CAST(:word AS VARCHAR)
                )
                ON CONFLICT (source_code, lang_code, scope_type, topic_code, word) DO UPDATE SET
                    skip_reason = EXCLUDED.skip_reason,
                    detail_note = COALESCE(EXCLUDED.detail_note, etl_word_skip_history.detail_note),
                    hit_count   = etl_word_skip_history.hit_count + 1,
                    updated_at  = NOW()
                """)
                .param("topicCode", topicCode)
                .param("word", word)
                .param("reason", skipReason)
                .param("note", safeNote, Types.VARCHAR)
                .update();
    }

    /** [all_batch] 현황판 행이 없으면 생성 (target_word_count는 테이블 기본값 유지) */
    public void ensureTopicProgress(String topicCode) {
        batchJdbc.sql("""
                INSERT INTO etl_topic_progress (topic_code)
                VALUES (:topicCode)
                ON CONFLICT (topic_code) DO NOTHING
                """)
                .param("topicCode", topicCode)
                .update();
    }

    /** [all_batch] 주제별 현황판 단건 조회 */
    public Optional<TopicProgress> findTopicProgress(String topicCode) {
        return batchJdbc.sql("""
                SELECT
                    topic_code,
                    target_word_count,
                    collect_status,
                    collected_word_count,
                    remaining_candidate_count,
                    translate_status
                FROM etl_topic_progress
                WHERE topic_code = :topicCode
                """)
                .param("topicCode", topicCode)
                .query((rs, rowNum) -> {
                    int rawTarget = rs.getInt("target_word_count");
                    Integer targetWordCount = rs.wasNull() ? null : rawTarget;
                    return new TopicProgress(
                            rs.getString("topic_code"),
                            targetWordCount,
                            rs.getString("collect_status"),
                            rs.getInt("collected_word_count"),
                            rs.getInt("remaining_candidate_count"),
                            rs.getString("translate_status")
                    );
                })
                .optional();
    }

    /** [all_batch] 해당 주제에 적용되는 전체 스킵 단어 수(GLOBAL + TOPIC) 집계 */
    public int countSkippedWordsForTopic(String topicCode) {
        Integer count = batchJdbc.sql("""
                SELECT COUNT(DISTINCT word)
                FROM etl_word_skip_history
                WHERE source_code = 'FREE_DICT'
                  AND lang_code = 'en'
                  AND (
                      (scope_type = 'GLOBAL' AND topic_code = '*')
                      OR (scope_type = 'TOPIC' AND topic_code = :topicCode)
                  )
                """)
                .param("topicCode", topicCode)
                .query(Integer.class)
                .single();
        return count != null ? count : 0;
    }

    /** [all_study] ACTIVE 상태 전체 topic_code 목록 조회 */
    public List<String> findAllActiveTopicCodes() {
        return studyJdbc.sql("""
                SELECT topic_code
                FROM topics
                WHERE record_status = 'ACTIVE'
                ORDER BY topic_code ASC
                """)
                .query(String.class)
                .list();
    }

    /** [all_study] 해당 주제가 ACTIVE 상태로 존재하는지 확인 (현황판 유령 행 방지) */
    public boolean existsActiveTopic(String topicCode) {
        Integer count = studyJdbc.sql("""
                SELECT COUNT(*)
                FROM topics
                WHERE topic_code = :topicCode
                  AND record_status = 'ACTIVE'
                """)
                .param("topicCode", topicCode)
                .query(Integer.class)
                .single();
        return count != null && count > 0;
    }

    /** [all_study] 주제별 실제 적재 단어·의미·예문 및 미번역 건수 집계 */
    public StudyTopicStats countStudyTopicStats(String topicCode, String targetLang) {
        return studyJdbc.sql("""
                SELECT
                    COUNT(DISTINCT l.lexeme_id)                                               AS word_count,
                    COUNT(DISTINCT ws.sense_id)                                               AS sense_count,
                    COUNT(DISTINCT s.sentence_id)                                             AS example_count,
                    COUNT(DISTINCT CASE WHEN ws.sense_id IS NOT NULL
                                         AND st.sense_id IS NULL THEN ws.sense_id END)        AS untranslated_senses,
                    COUNT(DISTINCT CASE WHEN s.sentence_id IS NOT NULL
                                         AND snt.sentence_id IS NULL THEN s.sentence_id END)  AS untranslated_examples
                FROM topics t
                LEFT JOIN sense_topics stp
                  ON stp.topic_id = t.topic_id AND stp.is_active = TRUE
                LEFT JOIN word_senses ws
                  ON ws.sense_id = stp.sense_id AND ws.record_status = 'ACTIVE'
                LEFT JOIN lexemes l
                  ON l.lexeme_id = ws.lexeme_id AND l.record_status = 'ACTIVE'
                LEFT JOIN sense_translations st
                  ON st.sense_id = ws.sense_id
                 AND st.target_lang_code = :targetLang
                 AND st.is_active = TRUE
                LEFT JOIN sense_sentences ss
                  ON ss.sense_id = ws.sense_id AND ss.is_active = TRUE
                LEFT JOIN sentences s
                  ON s.sentence_id = ss.sentence_id AND s.record_status = 'ACTIVE'
                LEFT JOIN sentence_translations snt
                  ON snt.sentence_id = s.sentence_id
                 AND snt.target_lang_code = :targetLang
                 AND snt.is_active = TRUE
                WHERE t.topic_code = :topicCode
                """)
                .param("topicCode", topicCode)
                .param("targetLang", targetLang)
                .query((rs, rowNum) -> new StudyTopicStats(
                        rs.getInt("word_count"),
                        rs.getInt("sense_count"),
                        rs.getInt("example_count"),
                        rs.getInt("untranslated_senses"),
                        rs.getInt("untranslated_examples")
                ))
                .single();
    }

    /** [wordAutoCollectStep 완료 후] 수집·잔여 후보·번역 현황 전체 갱신 (target_word_count 보존) */
    public TopicProgress updateCollectProgress(
            String topicCode,
            int poolCount,
            int remainingAfter,
            int readCount,
            int writtenCount,
            int skippedCount,
            String targetLang) {
        ensureTopicProgress(topicCode);
        TopicProgress current = findTopicProgress(topicCode).orElseThrow();
        StudyTopicStats stats = countStudyTopicStats(topicCode, targetLang);
        int skippedTotal = countSkippedWordsForTopic(topicCode);
        int safeRemaining = Math.max(0, remainingAfter);

        String collectStatus;
        if (current.targetWordCount() != null && stats.wordCount() >= current.targetWordCount()) {
            collectStatus = "TARGET_REACHED";
        } else if (safeRemaining == 0) {
            collectStatus = "EXHAUSTED";
        } else {
            collectStatus = "IN_PROGRESS";
        }

        String translateStatus = resolveTranslateStatus(stats);

        batchJdbc.sql("""
                UPDATE etl_topic_progress
                SET datamuse_pool_count        = :poolCount,
                    collected_word_count       = :collectedCount,
                    skipped_word_count         = :skippedTotal,
                    remaining_candidate_count  = :remainingAfter,
                    untranslated_sense_count   = :untranslatedSenses,
                    untranslated_example_count = :untranslatedExamples,
                    collect_status             = CAST(:collectStatus AS VARCHAR),
                    translate_status           = CAST(:translateStatus AS VARCHAR),
                    last_read_count            = :readCount,
                    last_written_count         = :writtenCount,
                    last_skipped_count         = :skippedCount,
                    last_collect_run_at        = NOW(),
                    collect_completed_at       = CASE
                        WHEN CAST(:collectStatus AS VARCHAR) IN ('TARGET_REACHED', 'EXHAUSTED')
                            THEN COALESCE(collect_completed_at, NOW())
                        ELSE NULL
                    END,
                    updated_at                 = NOW()
                WHERE topic_code = :topicCode
                """)
                .param("topicCode", topicCode)
                .param("poolCount", poolCount)
                .param("collectedCount", stats.wordCount())
                .param("skippedTotal", skippedTotal)
                .param("remainingAfter", safeRemaining)
                .param("untranslatedSenses", stats.untranslatedSenses())
                .param("untranslatedExamples", stats.untranslatedExamples())
                .param("collectStatus", collectStatus)
                .param("translateStatus", translateStatus)
                .param("readCount", readCount)
                .param("writtenCount", writtenCount)
                .param("skippedCount", skippedCount)
                .update();

        return new TopicProgress(
                topicCode,
                current.targetWordCount(),
                collectStatus,
                stats.wordCount(),
                safeRemaining,
                translateStatus
        );
    }

    /** [translationFillJob 완료 후] 수집 상태는 보존하고 번역 현황 컬럼만 갱신 */
    public StudyTopicStats updateTranslateProgress(String topicCode, String targetLang) {
        StudyTopicStats stats = countStudyTopicStats(topicCode, targetLang);
        String translateStatus = resolveTranslateStatus(stats);

        batchJdbc.sql("""
                INSERT INTO etl_topic_progress (
                    topic_code,
                    collected_word_count,
                    untranslated_sense_count,
                    untranslated_example_count,
                    translate_status,
                    last_translate_run_at
                ) VALUES (
                    :topicCode,
                    :collectedCount,
                    :untranslatedSenses,
                    :untranslatedExamples,
                    CAST(:translateStatus AS VARCHAR),
                    NOW()
                )
                ON CONFLICT (topic_code) DO UPDATE SET
                    collected_word_count       = EXCLUDED.collected_word_count,
                    untranslated_sense_count   = EXCLUDED.untranslated_sense_count,
                    untranslated_example_count = EXCLUDED.untranslated_example_count,
                    translate_status           = EXCLUDED.translate_status,
                    last_translate_run_at      = NOW(),
                    updated_at                 = NOW()
                """)
                .param("topicCode", topicCode)
                .param("collectedCount", stats.wordCount())
                .param("untranslatedSenses", stats.untranslatedSenses())
                .param("untranslatedExamples", stats.untranslatedExamples())
                .param("translateStatus", translateStatus)
                .update();

        return stats;
    }

    private String resolveTranslateStatus(StudyTopicStats stats) {
        return (stats.senseCount() > 0
                && stats.untranslatedSenses() == 0
                && stats.untranslatedExamples() == 0)
                ? "COMPLETED"
                : "PENDING";
    }

    private String safeNormalize(String text) {
        if (text == null || text.isBlank()) return "";
        return HashNormalizer.normalizeWord(text);
    }

    private String truncate(String text, int maxLen) {
        if (text == null || text.isBlank()) return null;
        String trimmed = text.trim();
        return trimmed.length() <= maxLen ? trimmed : trimmed.substring(0, maxLen);
    }
}