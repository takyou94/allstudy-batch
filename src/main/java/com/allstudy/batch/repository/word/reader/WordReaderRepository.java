package com.allstudy.batch.repository.word.reader;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * [Job 1 Reader 전담 Repository]
 * - 현재 주제에 이미 저장된 원형 표제어 + 활용형(lexeme_forms) 조회
 */
@Repository
public class WordReaderRepository {

    private final JdbcClient studyJdbc;

    public WordReaderRepository(@Qualifier("studyJdbcClient") JdbcClient studyJdbc) {
        this.studyJdbc = studyJdbc;
    }

    /** 현재 주제에 이미 ACTIVE로 저장된 원형 + 활용형 목록 조회 */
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
}