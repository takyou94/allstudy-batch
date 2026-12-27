package com.allstudy.batch.job.translation;

import com.allstudy.batch.common.HashNormalizer;
import com.allstudy.batch.job.translation.TranslationModels.SentenceTarget;
import com.allstudy.batch.repository.translation.reader.TranslationReaderRepository;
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
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * [translationFillJob Step 2 Reader: Step 1 이후 잔여 미번역 예문 묶음 읽기]
 * - TranslationReaderRepository에서 대상을 조회해 API 1회 호출 단위(5건)로 분할 전달
 */
@Slf4j
@Component
@StepScope
public class SentenceTranslationReader implements ItemReader<List<SentenceTarget>>, StepExecutionListener {

    private static final int BATCH_SIZE = 5;

    private final TranslationReaderRepository readerRepository;
    private final String targetLang;
    private final int maxItems;
    private final String topicCode;
    private final String retranslateSource;

    private JobExecution jobExecution;
    private Iterator<List<SentenceTarget>> batchIterator;

    /** 의존성 주입 및 실행 파라미터(targetLang, maxItems, topic, retranslateSource) 초기화 */
    public SentenceTranslationReader(
            TranslationReaderRepository readerRepository,
            @Value("#{jobParameters['targetLang'] ?: 'ko'}") String targetLang,
            @Value("#{jobParameters['maxItems'] ?: 30}") int maxItems,
            @Value("#{jobParameters['topic'] ?: ''}") String topic,
            @Value("#{jobParameters['retranslateSource'] ?: ''}") String retranslateSource) {
        this.readerRepository = readerRepository;
        this.targetLang = (targetLang == null || targetLang.isBlank())
                ? "ko"
                : targetLang.trim().toLowerCase(Locale.ROOT);
        this.maxItems = Math.max(maxItems, 1);
        this.topicCode = (topic == null || topic.isBlank()) ? "" : HashNormalizer.normalizeWord(topic);
        this.retranslateSource = (retranslateSource == null) ? "" : retranslateSource.trim();
    }

    /** Step 시작 시 Step 1과 429 한도 상태를 공유하기 위한 JobExecution 보관 */
    @Override
    public void beforeStep(StepExecution stepExecution) {
        this.jobExecution = stepExecution.getJobExecution();
    }

    /** 429 한도 미도달 시 최초 1회 잔여 예문 대상을 조회한 뒤 5건 묶음 단위로 반환 */
    @Override
    public List<SentenceTarget> read() {
        if (isQuotaExhausted()) {
            log.warn("[SentenceTrReader] Gemini 429 한도 도달로 잔여 예문 번역을 안전 중단합니다.");
            return null;
        }

        if (batchIterator == null) {
            List<SentenceTarget> targets = readerRepository.findSentenceTargets(
                    targetLang, topicCode, retranslateSource, maxItems);
            log.info("[SentenceTrReader] 미번역 잔여 예문 조회 완료 - targetLang={}, topic='{}', 조회={}건 (요청 상한={})",
                    targetLang, topicCode, targets.size(), maxItems);
            batchIterator = partition(targets, BATCH_SIZE).iterator();
        }
        return batchIterator.hasNext() ? batchIterator.next() : null;
    }

    /** Step 1 또는 이전 Chunk에서 Gemini 429 한도 초과 신호가 기록되었는지 확인 */
    private boolean isQuotaExhausted() {
        return jobExecution != null
                && Boolean.TRUE.equals(jobExecution.getExecutionContext().get(TranslationModels.QUOTA_EXHAUSTED_KEY));
    }

    /** 전체 조회 목록을 API 묶음 크기(BATCH_SIZE) 단위로 분할 */
    private <T> List<List<T>> partition(List<T> source, int size) {
        List<List<T>> batches = new ArrayList<>();
        for (int i = 0; i < source.size(); i += size) {
            batches.add(source.subList(i, Math.min(i + size, source.size())));
        }
        return batches;
    }
}