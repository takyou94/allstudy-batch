package com.allstudy.batch.repository.word.reader;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * [Job 1 Reader 전담 Repository]
 * - all_study DB: 현재 주제에 이미 저장된 원형 표제어 + 활용형(lexeme_forms) 조회
 * - all_batch DB: 영구(GLOBAL) 및 현재 주제(TOPIC) 스킵 이력 조회
 */
@Repository
public class WordReaderRepository {

    private final JdbcClient studyJdbc;
    private final JdbcClient batchJdbc;

    public WordReaderRepository(
            @Qualifier("studyJdbcClient") JdbcClient studyJdbc,
            @Qualifier("batchJdbcClient") JdbcClient batchJdbc) {
        this.studyJdbc = studyJdbc;
        this.batchJdbc = batchJdbc;
    }

    /** [all_study] 현재 주제에 이미 ACTIVE로 저장된 원형 + 활용형 목록 조회 */
    public Set<String> findExistingWordsAndFormsByTopic(String topicCode) {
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

    /** [all_batch] 전 주제 공통(GLOBAL) + 현재 주제 한정(TOPIC) 스킵 단어 목록 조회 */
    public Set<String> findSkippedWordsForTopic(String topicCode) {
        List<String> skipped = batchJdbc.sql("""
                SELECT DISTINCT word
                FROM etl_word_skip_history
                WHERE source_code = 'FREE_DICT'
                  AND lang_code = 'en'
                  AND (
                      (scope_type = 'GLOBAL' AND topic_code = '*')
                      OR (scope_type = 'TOPIC' AND topic_code = :topicCode)
                  )
                """)
                .param("topicCode", topicCode)
                .query(String.class)
                .list();

        return new HashSet<>(skipped);
    }
}