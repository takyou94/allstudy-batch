package com.allstudy.batch.repository.word.processor;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * [Job 1 Processor 전담 Repository]
 * - all_batch DB: raw_payload_snapshot에서 기수집 Free Dictionary 원본 JSON 캐시 SELECT
 * - all_study DB: lexeme_forms 활용형 역추적, 원형 존재/주제 매핑 확인, word_senses 의미 대조 SELECT
 */
@Repository
public class WordProcessorRepository {

    private final JdbcClient studyJdbc;
    private final JdbcClient batchJdbc;

    /** all_study / all_batch 전용 JdbcClient 주입 */
    public WordProcessorRepository(
            @Qualifier("studyJdbcClient") JdbcClient studyJdbc,
            @Qualifier("batchJdbcClient") JdbcClient batchJdbc) {
        this.studyJdbc = studyJdbc;
        this.batchJdbc = batchJdbc;
    }

    /** DB에 기저장된 원형 단어의 개별 의미(품사·해시·영영 정의) 조회 결과 DTO */
    public record DbSense(
            String partOfSpeech,
            String senseHash,
            String definitionOrigin
    ) {}

    /** 동일 의미 해시를 공유하는 DB 기저장 단어 조회 결과 DTO */
    public record DbSenseMatch(
            String normalizedHeadword,
            String partOfSpeech,
            String senseHash,
            String definitionOrigin
    ) {}

    /** [all_batch] 기저장된 Free Dictionary 원본 JSON 스냅샷 조회 (외부 HTTP 호출 절감용) */
    public Optional<String> findRawDictSnapshot(String normalizedWord) {
        return batchJdbc.sql("""
                SELECT payload::text
                FROM raw_payload_snapshot
                WHERE source_code = 'FREE_DICT'
                  AND domain_type = 'WORD_DICT'
                  AND lang_code = 'en'
                  AND external_key = :word
                """)
                .param("word", normalizedWord)
                .query(String.class)
                .optional();
    }

    /** [all_study] lexeme_forms에서 활용형 철자에 매핑된 원형 표제어(normalized_headword) 역조회 */
    public Optional<String> findCanonicalHeadwordByForm(String normalizedForm) {
        return studyJdbc.sql("""
                SELECT l.normalized_headword
                FROM lexeme_forms lf
                JOIN lexemes l
                  ON l.lexeme_id = lf.lexeme_id
                 AND l.lang_code = 'en'
                 AND l.lemma_type = 'WORD'
                 AND l.record_status = 'ACTIVE'
                WHERE lf.is_active = TRUE
                  AND lf.normalized_form = :form
                ORDER BY l.frequency_score DESC NULLS LAST, l.lexeme_id ASC
                LIMIT 1
                """)
                .param("form", normalizedForm)
                .query(String.class)
                .optional();
    }

    /** [all_study] lexemes에 해당 영단어 원형이 ACTIVE 상태로 존재하는지 확인 */
    public boolean existsActiveLexeme(String normalizedWord) {
        return Boolean.TRUE.equals(studyJdbc.sql("""
                SELECT EXISTS (
                    SELECT 1
                    FROM lexemes
                    WHERE lang_code = 'en'
                      AND normalized_headword = :word
                      AND lemma_type = 'WORD'
                      AND record_status = 'ACTIVE'
                )
                """)
                .param("word", normalizedWord)
                .query(Boolean.class)
                .single());
    }

    /** [all_study] 해당 영단어 원형이 현재 주제(topicCode)에 ACTIVE로 매핑되어 있는지 확인 */
    public boolean isActiveInTopic(String normalizedWord, String topicCode) {
        return Boolean.TRUE.equals(studyJdbc.sql("""
                SELECT EXISTS (
                    SELECT 1
                    FROM lexemes l
                    JOIN word_senses ws
                      ON ws.lexeme_id = l.lexeme_id
                     AND ws.record_status = 'ACTIVE'
                    JOIN sense_topics st
                      ON st.sense_id = ws.sense_id
                     AND st.is_active = TRUE
                    JOIN topics t
                      ON t.topic_id = st.topic_id
                     AND t.record_status = 'ACTIVE'
                    WHERE l.lang_code = 'en'
                      AND l.normalized_headword = :word
                      AND l.lemma_type = 'WORD'
                      AND l.record_status = 'ACTIVE'
                      AND t.topic_code = :topicCode
                )
                """)
                .param("word", normalizedWord)
                .param("topicCode", topicCode)
                .query(Boolean.class)
                .single());
    }

    /** [all_study] 특정 원형 표제어의 ACTIVE 의미 목록(품사·해시·영영 정의) 조회 */
    public List<DbSense> findActiveSensesByWord(String normalizedWord) {
        return studyJdbc.sql("""
                SELECT
                    ws.part_of_speech,
                    ws.sense_hash,
                    ws.definition_origin
                FROM word_senses ws
                JOIN lexemes l
                  ON l.lexeme_id = ws.lexeme_id
                WHERE l.lang_code = 'en'
                  AND l.normalized_headword = :word
                  AND l.lemma_type = 'WORD'
                  AND l.record_status = 'ACTIVE'
                  AND ws.record_status = 'ACTIVE'
                """)
                .param("word", normalizedWord)
                .query((rs, rowNum) -> new DbSense(
                        rs.getString("part_of_speech"),
                        rs.getString("sense_hash"),
                        rs.getString("definition_origin")
                ))
                .list();
    }

    /** [all_study] 현재 주제 내에서 동일 sense_hash를 공유하는 다른 표제어 의미 목록 조회 */
    public List<DbSenseMatch> findActiveSensesByHashesInTopic(
            String excludeWord, String topicCode, Set<String> senseHashes) {
        if (senseHashes == null || senseHashes.isEmpty()) return List.of();

        return studyJdbc.sql("""
                SELECT
                    l.normalized_headword,
                    ws.part_of_speech,
                    ws.sense_hash,
                    ws.definition_origin
                FROM word_senses ws
                JOIN lexemes l
                  ON l.lexeme_id = ws.lexeme_id
                JOIN sense_topics st
                  ON st.sense_id = ws.sense_id
                 AND st.is_active = TRUE
                JOIN topics t
                  ON t.topic_id = st.topic_id
                 AND t.record_status = 'ACTIVE'
                WHERE l.lang_code = 'en'
                  AND l.lemma_type = 'WORD'
                  AND l.record_status = 'ACTIVE'
                  AND l.normalized_headword <> :word
                  AND ws.record_status = 'ACTIVE'
                  AND t.topic_code = :topicCode
                  AND ws.sense_hash IN (:hashes)
                """)
                .param("word", excludeWord)
                .param("topicCode", topicCode)
                .param("hashes", senseHashes)
                .query((rs, rowNum) -> new DbSenseMatch(
                        rs.getString("normalized_headword"),
                        rs.getString("part_of_speech"),
                        rs.getString("sense_hash"),
                        rs.getString("definition_origin")
                ))
                .list();
    }
}