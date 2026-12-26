package com.allstudy.batch.job.translation;

import com.allstudy.batch.common.HashNormalizer;
import com.allstudy.batch.job.translation.TranslationModels.SenseTarget;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.listener.StepExecutionListener;
import org.springframework.batch.core.step.StepExecution;
import org.springframework.batch.infrastructure.item.ItemReader;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@StepScope
public class SenseTranslationReader implements ItemReader<List<SenseTarget>>, StepExecutionListener {

    private static final int BATCH_SIZE = 5;

    private final JdbcClient studyJdbc;
    private final String targetLang;
    private final int maxItems;
    private final String topicCode;
    private final String retranslateSource;

    private JobExecution jobExecution;
    private Iterator<List<SenseTarget>> batchIterator;

    public SenseTranslationReader(
            @Qualifier("studyJdbcClient") JdbcClient studyJdbc,
            @Value("#{jobParameters['targetLang'] ?: 'ko'}") String targetLang,
            @Value("#{jobParameters['maxItems'] ?: 30}") int maxItems,
            @Value("#{jobParameters['topic'] ?: ''}") String topic,
            @Value("#{jobParameters['retranslateSource'] ?: ''}") String retranslateSource) {
        this.studyJdbc = studyJdbc;
        this.targetLang = targetLang.trim().toLowerCase(Locale.ROOT);
        this.maxItems = Math.max(maxItems, 1);
        this.topicCode = (topic == null || topic.isBlank()) ? "" : HashNormalizer.normalizeWord(topic);
        this.retranslateSource = (retranslateSource == null) ? "" : retranslateSource.trim();
    }

    @Override
    public void beforeStep(StepExecution stepExecution) {
        this.jobExecution = stepExecution.getJobExecution();
    }

    @Override
    public List<SenseTarget> read() {
        if (isQuotaExhausted()) {
            log.warn("[SenseTrReader] Gemini 429 한도 도달로 잔여 의미 번역을 안전 중단합니다.");
            return null;
        }

        if (batchIterator == null) {
            List<SenseTarget> targets = loadTargets();
            log.info("[SenseTrReader] 미번역 의미 조회 완료 - targetLang={}, topic='{}', 조회={}건 (요청 상한={})",
                    targetLang, topicCode, targets.size(), maxItems);
            batchIterator = partition(targets, BATCH_SIZE).iterator();
        }
        return batchIterator.hasNext() ? batchIterator.next() : null;
    }

    private List<SenseTarget> loadTargets() {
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
                ORDER BY l.frequency_score DESC NULLS LAST, ws.is_primary DESC, ws.display_order ASC, ws.sense_id ASC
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

    private boolean isQuotaExhausted() {
        return jobExecution != null
                && Boolean.TRUE.equals(jobExecution.getExecutionContext().get(TranslationModels.QUOTA_EXHAUSTED_KEY));
    }

    private <T> List<List<T>> partition(List<T> source, int size) {
        List<List<T>> batches = new ArrayList<>();
        for (int i = 0; i < source.size(); i += size) {
            batches.add(new ArrayList<>(source.subList(i, Math.min(i + size, source.size()))));
        }
        return batches;
    }
}