package com.allstudy.batch.repository.word.reader;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * [Job 1 Reader 전담 Repository]
 * - all_study DB에서 현재 주제에 이미 적재된 원형 표제어 및 활용형(lexeme_forms) 목록을 조회
 */
@Repository
public class WordReaderRepository {

    private final JdbcClient studyJdbc;

    /** all_study 전용 JdbcClient 주입 */
    public WordReaderRepository(@Qualifier("studyJdbcClient") JdbcClient studyJdbc) {
        this.studyJdbc = studyJdbc;
    }

    /**
     * [all_study] 현재 주제에 이미 ACTIVE로 적재된 원형 표제어 + 기등록 활용형 집합 조회
     * - 독립 -ing 명사 보호 목록(preservedIngNouns)은 원형으로 직접 적재되기 전까지 활용형 제외 대상에서 보호
     */
    public Set<String> findExistingWordsAndFormsByTopic(String topicCode, Set<String> preservedIngNouns) {
        if (preservedIngNouns == null || preservedIngNouns.isEmpty()) {
            List<String> words = studyJdbc.sql("""
                    SELECT l.normalized_headword AS word
                    FROM lexemes l
                    JOIN word_senses ws ON ws.lexeme_id = l.lexeme_id AND ws.record_status = 'ACTIVE'
                    JOIN sense_topics st ON st.sense_id = ws.sense_id AND st.is_active = TRUE
                    JOIN topics t ON t.topic_id = st.topic_id AND t.record_status = 'ACTIVE'
                    WHERE l.lang_code = 'en'
                      AND l.lemma_type = 'WORD'
                      AND l.record_status = 'ACTIVE'
                      AND t.topic_code = :topicCode
                    UNION
                    SELECT lf.normalized_form AS word
                    FROM lexeme_forms lf
                    JOIN lexemes l ON l.lexeme_id = lf.lexeme_id AND l.record_status = 'ACTIVE'
                    JOIN word_senses ws ON ws.lexeme_id = l.lexeme_id AND ws.record_status = 'ACTIVE'
                    JOIN sense_topics st ON st.sense_id = ws.sense_id AND st.is_active = TRUE
                    JOIN topics t ON t.topic_id = st.topic_id AND t.record_status = 'ACTIVE'
                    WHERE lf.is_active = TRUE
                      AND l.lang_code = 'en'
                      AND l.lemma_type = 'WORD'
                      AND t.topic_code = :topicCode
                    """)
                    .param("topicCode", topicCode)
                    .query(String.class)
                    .list();
            return new HashSet<>(words);
        }

        List<String> words = studyJdbc.sql("""
                SELECT l.normalized_headword AS word
                FROM lexemes l
                JOIN word_senses ws ON ws.lexeme_id = l.lexeme_id AND ws.record_status = 'ACTIVE'
                JOIN sense_topics st ON st.sense_id = ws.sense_id AND st.is_active = TRUE
                JOIN topics t ON t.topic_id = st.topic_id AND t.record_status = 'ACTIVE'
                WHERE l.lang_code = 'en'
                  AND l.lemma_type = 'WORD'
                  AND l.record_status = 'ACTIVE'
                  AND t.topic_code = :topicCode
                UNION
                SELECT lf.normalized_form AS word
                FROM lexeme_forms lf
                JOIN lexemes l ON l.lexeme_id = lf.lexeme_id AND l.record_status = 'ACTIVE'
                JOIN word_senses ws ON ws.lexeme_id = l.lexeme_id AND ws.record_status = 'ACTIVE'
                JOIN sense_topics st ON st.sense_id = ws.sense_id AND st.is_active = TRUE
                JOIN topics t ON t.topic_id = st.topic_id AND t.record_status = 'ACTIVE'
                WHERE lf.is_active = TRUE
                  AND l.lang_code = 'en'
                  AND l.lemma_type = 'WORD'
                  AND t.topic_code = :topicCode
                  AND lf.normalized_form NOT IN (:preservedIngNouns)
                """)
                .param("topicCode", topicCode)
                .param("preservedIngNouns", preservedIngNouns)
                .query(String.class)
                .list();
        return new HashSet<>(words);
    }
}