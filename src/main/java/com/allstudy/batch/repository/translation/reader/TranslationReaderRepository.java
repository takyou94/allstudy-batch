package com.allstudy.batch.repository.translation.reader;

import com.allstudy.batch.job.translation.TranslationModels.SenseTarget;
import com.allstudy.batch.job.translation.TranslationModels.SentenceTarget;
import java.util.List;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * [translationFillJob Reader 전담 Repository]
 * - all_study DB에서 Step 1(미번역 의미 + 대표 예문) 및 Step 2(잔여 미번역 예문) 대상을 조회
 * - is_active = TRUE로 이미 번역된 행은 retranslateSource 미지정 시 자동 스킵
 */
@Repository
public class TranslationReaderRepository {

    private final JdbcClient studyJdbc;

    /** all_study 전용 JdbcClient 주입 */
    public TranslationReaderRepository(@Qualifier("studyJdbcClient") JdbcClient studyJdbc) {
        this.studyJdbc = studyJdbc;
    }

    /** [Step 1] 미번역(또는 재번역 대상) 단어 의미와 연결된 대표 예문 조회 */
    public List<SenseTarget> findSenseTargets(
            String targetLang, String topicCode, String retranslateSource, int maxItems) {
        return studyJdbc.sql("""
                SELECT
                    ws.sense_id,
                    l.headword,
                    ws.part_of_speech,
                    COALESCE(tp.topic_code, '') AS topic_code,
                    ws.definition_origin,
                    ex.sentence_id              AS primary_sentence_id,
                    ex.content                  AS primary_example
                FROM word_senses ws
                JOIN lexemes l
                  ON l.lexeme_id = ws.lexeme_id
                 AND l.record_status = 'ACTIVE'
                LEFT JOIN LATERAL (
                    SELECT t.topic_code
                    FROM sense_topics st
                    JOIN topics t ON t.topic_id = st.topic_id AND t.record_status = 'ACTIVE'
                    WHERE st.sense_id = ws.sense_id AND st.is_active = TRUE
                    ORDER BY st.is_primary DESC, st.topic_id ASC
                    LIMIT 1
                ) tp ON TRUE
                LEFT JOIN LATERAL (
                    SELECT s.sentence_id, s.content
                    FROM sense_sentences ss
                    JOIN sentences s ON s.sentence_id = ss.sentence_id AND s.record_status = 'ACTIVE'
                    WHERE ss.sense_id = ws.sense_id AND ss.is_active = TRUE
                    ORDER BY ss.is_primary DESC, ss.display_order ASC, ss.sentence_id ASC
                    LIMIT 1
                ) ex ON TRUE
                LEFT JOIN sense_translations str
                  ON str.sense_id = ws.sense_id
                 AND str.target_lang_code = :targetLang
                WHERE ws.record_status = 'ACTIVE'
                  AND ws.definition_origin IS NOT NULL
                  AND BTRIM(ws.definition_origin) <> ''
                  AND (
                      str.sense_id IS NULL
                      OR str.is_active = FALSE
                      OR (:retranslateSource <> '' AND str.source_code = :retranslateSource AND str.is_verified = FALSE)
                  )
                  AND (
                      :topicCode = ''
                      OR EXISTS (
                          SELECT 1
                          FROM sense_topics st2
                          JOIN topics t2 ON t2.topic_id = st2.topic_id
                          WHERE st2.sense_id = ws.sense_id
                            AND st2.is_active = TRUE
                            AND t2.topic_code = :topicCode
                      )
                  )
                ORDER BY l.frequency_score DESC NULLS LAST, ws.is_primary DESC, ws.sense_id ASC
                LIMIT :maxItems
                """)
                .param("targetLang", targetLang)
                .param("retranslateSource", retranslateSource)
                .param("topicCode", topicCode)
                .param("maxItems", maxItems)
                .query((rs, rowNum) -> {
                    long rawSentenceId = rs.getLong("primary_sentence_id");
                    Long sentenceId = rs.wasNull() ? null : rawSentenceId;
                    return new SenseTarget(
                            rs.getLong("sense_id"),
                            rs.getString("headword"),
                            rs.getString("part_of_speech"),
                            rs.getString("topic_code"),
                            rs.getString("definition_origin"),
                            sentenceId,
                            rs.getString("primary_example")
                    );
                })
                .list();
    }

    /** [Step 2] Step 1 이후에도 번역이 비어 있는(또는 재번역 대상인) 잔여 예문 조회 */
    public List<SentenceTarget> findSentenceTargets(
            String targetLang, String topicCode, String retranslateSource, int maxItems) {
        return studyJdbc.sql("""
                SELECT
                    s.sentence_id,
                    s.content,
                    COALESCE(ctx.headword, '')          AS headword,
                    COALESCE(ctx.part_of_speech, '')    AS part_of_speech,
                    COALESCE(ctx.definition_origin, '') AS definition_origin
                FROM sentences s
                LEFT JOIN LATERAL (
                    SELECT
                        l.headword,
                        ws.part_of_speech,
                        ws.definition_origin,
                        l.frequency_score
                    FROM sense_sentences ss
                    JOIN word_senses ws
                      ON ws.sense_id = ss.sense_id
                     AND ws.record_status = 'ACTIVE'
                    JOIN lexemes l
                      ON l.lexeme_id = ws.lexeme_id
                     AND l.record_status = 'ACTIVE'
                    WHERE ss.sentence_id = s.sentence_id
                      AND ss.is_active = TRUE
                    ORDER BY ss.is_primary DESC, ws.is_primary DESC, ss.sense_id ASC
                    LIMIT 1
                ) ctx ON TRUE
                LEFT JOIN sentence_translations snt
                  ON snt.sentence_id = s.sentence_id
                 AND snt.target_lang_code = :targetLang
                WHERE s.record_status = 'ACTIVE'
                  AND s.content IS NOT NULL
                  AND BTRIM(s.content) <> ''
                  AND (
                      snt.sentence_id IS NULL
                      OR snt.is_active = FALSE
                      OR (:retranslateSource <> '' AND snt.source_code = :retranslateSource AND snt.is_verified = FALSE)
                  )
                  AND (
                      :topicCode = ''
                      OR EXISTS (
                          SELECT 1
                          FROM sense_sentences ss2
                          JOIN word_senses ws2
                            ON ws2.sense_id = ss2.sense_id
                           AND ws2.record_status = 'ACTIVE'
                          JOIN sense_topics st2
                            ON st2.sense_id = ws2.sense_id
                           AND st2.is_active = TRUE
                          JOIN topics t2
                            ON t2.topic_id = st2.topic_id
                           AND t2.record_status = 'ACTIVE'
                          WHERE ss2.sentence_id = s.sentence_id
                            AND ss2.is_active = TRUE
                            AND t2.topic_code = :topicCode
                      )
                  )
                ORDER BY ctx.frequency_score DESC NULLS LAST, s.sentence_id ASC
                LIMIT :maxItems
                """)
                .param("targetLang", targetLang)
                .param("retranslateSource", retranslateSource)
                .param("topicCode", topicCode)
                .param("maxItems", maxItems)
                .query((rs, rowNum) -> new SentenceTarget(
                        rs.getLong("sentence_id"),
                        rs.getString("content"),
                        rs.getString("headword"),
                        rs.getString("part_of_speech"),
                        rs.getString("definition_origin")
                ))
                .list();
    }
}