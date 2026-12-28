package com.allstudy.batch.job.translation;

import com.allstudy.batch.client.GeminiTranslationClient;
import com.allstudy.batch.client.GeminiTranslationClient.QuotaExceededException;
import com.allstudy.batch.client.GeminiTranslationClient.RawSentenceTranslation;
import com.allstudy.batch.job.translation.TranslationModels.SentenceTarget;
import com.allstudy.batch.job.translation.TranslationModels.SentenceTranslationResult;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.listener.StepExecutionListener;
import org.springframework.batch.core.step.StepExecution;
import org.springframework.batch.infrastructure.item.ItemProcessor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * [translationFillJob Step 2 Processor: 잔여 예문 묶음 번역 및 품질 검증]
 * - 최대 5건씩 Gemini API 호출 -> 품질 게이트 통과분만 Writer로 전달
 */
@Slf4j
@Component
@StepScope
public class SentenceTranslationProcessor
        implements ItemProcessor<List<SentenceTarget>, List<SentenceTranslationResult>>, StepExecutionListener {

    private final GeminiTranslationClient geminiClient;
    private final TranslationQualityValidator validator;
    private final String targetLang;
    private JobExecution jobExecution;

    public SentenceTranslationProcessor(
            GeminiTranslationClient geminiClient,
            TranslationQualityValidator validator,
            @Value("#{jobParameters['targetLang']}") String targetLang) {
        if (targetLang == null || targetLang.isBlank()) {
            throw new IllegalArgumentException("[입력 필요] targetLang 파라미터는 필수입니다.");
        }
        this.geminiClient = geminiClient;
        this.validator = validator;
        this.targetLang = targetLang.trim().toLowerCase(Locale.ROOT);
    }

    @Override
    public void beforeStep(StepExecution stepExecution) {
        this.jobExecution = stepExecution.getJobExecution();
    }

    @Override
    public List<SentenceTranslationResult> process(List<SentenceTarget> batch) throws Exception {
        if (batch == null || batch.isEmpty()) return null;

        // 무료 티어 분당 요청 한도 보호용 간격
        Thread.sleep(1500);

        List<RawSentenceTranslation> rawList;
        try {
            rawList = geminiClient.translateSentenceBatch(batch, targetLang);
        } catch (QuotaExceededException e) {
            log.warn("[SentenceTrProcessor] Gemini 무료 한도(429) 도달 — 안전 조기 종료합니다.");
            if (jobExecution != null) {
                jobExecution.getExecutionContext().put(TranslationModels.QUOTA_EXHAUSTED_KEY, Boolean.TRUE);
            }
            return null;
        }

        Map<Long, SentenceTarget> targetMap = batch.stream()
                .collect(Collectors.toMap(SentenceTarget::sentenceId, Function.identity(), (a, b) -> a));

        Set<Long> seenIds = new HashSet<>();
        List<SentenceTranslationResult> passed = new ArrayList<>();

        for (RawSentenceTranslation raw : rawList) {
            SentenceTarget target = targetMap.get(raw.sentenceId());
            if (target == null || !seenIds.add(raw.sentenceId())) continue;

            if (!validator.isValidSentenceTranslation(raw.translatedText(), target.content(), targetLang)) {
                log.warn("[QualityGate] 예문 번역 탈락 - sentenceId={}, translated='{}'",
                        target.sentenceId(), raw.translatedText());
                continue;
            }

            passed.add(new SentenceTranslationResult(
                    target.sentenceId(),
                    targetLang,
                    raw.translatedText().trim()
            ));
        }

        log.info("[SentenceTrProcessor] 잔여 예문 번역 완료 - 요청={}건, 품질통과={}건", batch.size(), passed.size());
        return passed.isEmpty() ? null : passed;
    }
}