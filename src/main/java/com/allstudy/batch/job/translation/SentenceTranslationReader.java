package com.allstudy.batch.job.translation;

import com.allstudy.batch.common.HashNormalizer;
import com.allstudy.batch.job.translation.TranslationModels.SentenceTarget;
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
public class SentenceTranslationReader implements ItemReader<List<SentenceTarget>>, StepExecutionListener {

    private static final int BATCH_SIZE = 5;

    private final JdbcClient studyJdbc;
    private final String targetLang;
    private final int maxItems;
    private final String topicCode;
    private final String retranslateSource;

    private JobExecution jobExecution;
    private Iterator<List<SentenceTarget>> batchIterator;

    public SentenceTranslationReader(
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
    public List<SentenceTarget> read() {
        if (isQuotaExhausted()) {
            log.warn("[SentenceTrReader] Gemini 429 한도 도달로 잔여 예문 번역을 안전 중단합니다.");
            return null;
        }

        if (batchIterator == null) {
            List<SentenceTarget> targets = loadTargets();
            log.info("[SentenceTrReader] 잔여 미번역 예문 조회 완료 - targetLang={}, topic='{}', 조회={}건 (요청 상한={})",
                    targetLang, topicCode, targets.size(), maxItems);
            batchIterator = partition(targets, BATCH_SIZE).iterator();
        }
        return batchIterator.hasNext() ? batchIterator.next() : null;
    }

    private List<SentenceTarget> loadTargets() {
        return studyJdbc.sql("""
                SELECT
                    s.sentence_id,
                    s.content,
                    ctx.headword,
                    ctx.part_of_speech,
                    ctx.definition_origin
                FROM sentences s
                LEFT JOIN LATERAL (
                    SELECT
                        l.headword,
                        ws.part_of_speech,
                        ws.definition_origin
                    FROM sense_sentences ss
                    JOIN word_senses ws
                      ON ws.sense_id = ss.sense_id
                     AND ws.record_status = 'ACTIVE'
                    JOIN lexemes l
                      ON l.lexeme_id = ws.lexeme_id
                     AND l.record_status = 'ACTIVE'
                    WHERE ss.sentence_id = s.sentence_id
                      AND ss.is_active = TRUE
                    ORDER BY ss.is_primary DESC, ws.is_primary DESC, ws.sense_id ASC
                    LIMIT 1
                ) ctx ON TRUE
                LEFT JOIN sentence_translations str
                  ON str.sentence_id = s.sentence_id
                 AND str.target_lang_code = :targetLang
                WHERE s.record_status = 'ACTIVE'
                  AND s.content IS NOT NULL
                  AND BTRIM(s.content) <> ''
                  AND (
                      str.sentence_id IS NULL
                      OR str.is_active = FALSE
                      OR (:retranslateSource <> '' AND str.source_code = :retranslateSource AND str.is_verified = FALSE)
                  )
                  AND (
                      :topicCode = ''
                      OR EXISTS (
                          SELECT 1
                          FROM sense_sentences ss2
                          JOIN sense_topics st2
                            ON st2.sense_id = ss2.sense_id
                           AND st2.is_active = TRUE
                          JOIN topics t2
                            ON t2.topic_id = st2.topic_id
                           AND t2.record_status = 'ACTIVE'
                          WHERE ss2.sentence_id = s.sentence_id
                            AND ss2.is_active = TRUE
                            AND t2.topic_code = :topicCode
                      )
                  )
                ORDER BY s.sentence_id ASC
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