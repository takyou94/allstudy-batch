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

    public SentenceTranslationReader(
            TranslationReaderRepository readerRepository,
            @Value("#{jobParameters['targetLang']}") String targetLang,
            @Value("#{jobParameters['maxItems']}") Object rawMaxItems,
            @Value("#{jobParameters['topic']}") String topic,
            @Value("#{jobParameters['retranslateSource']}") String retranslateSource) {
        this.readerRepository = readerRepository;
        this.targetLang = requireTargetLang(targetLang);
        this.maxItems = parsePositiveInt(rawMaxItems, "maxItems");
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
            List<SentenceTarget> targets = readerRepository.findSentenceTargets(
                    targetLang, topicCode, retranslateSource, maxItems);
            log.info("[SentenceTrReader] 미번역 잔여 예문 조회 완료 - targetLang={}, topic='{}', 조회={}건 (요청 상한={})",
                    targetLang, topicCode, targets.size(), maxItems);
            batchIterator = partition(targets, BATCH_SIZE).iterator();
        }
        return batchIterator.hasNext() ? batchIterator.next() : null;
    }

    private boolean isQuotaExhausted() {
        return jobExecution != null
                && Boolean.TRUE.equals(jobExecution.getExecutionContext().get(TranslationModels.QUOTA_EXHAUSTED_KEY));
    }

    private <T> List<List<T>> partition(List<T> source, int size) {
        List<List<T>> batches = new ArrayList<>();
        for (int i = 0; i < source.size(); i += size) {
            batches.add(source.subList(i, Math.min(i + size, source.size())));
        }
        return batches;
    }

    private String requireTargetLang(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("[입력 필요] targetLang 파라미터는 필수입니다.");
        }
        return value.trim().toLowerCase(Locale.ROOT);
    }

    private int parsePositiveInt(Object rawValue, String paramName) {
        if (rawValue == null || rawValue.toString().isBlank()) {
            throw new IllegalArgumentException("[입력 필요] " + paramName + " 파라미터는 필수입니다.");
        }
        try {
            int value = Integer.parseInt(rawValue.toString().trim());
            if (value <= 0) {
                throw new IllegalArgumentException("[입력 오류] " + paramName + "는 1 이상이어야 합니다. 입력값=" + rawValue);
            }
            return value;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("[입력 오류] " + paramName + "는 숫자여야 합니다. 입력값=" + rawValue);
        }
    }
}