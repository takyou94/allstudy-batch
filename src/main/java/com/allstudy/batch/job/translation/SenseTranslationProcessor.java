package com.allstudy.batch.job.translation;

import com.allstudy.batch.client.GeminiTranslationClient;
import com.allstudy.batch.client.GeminiTranslationClient.QuotaExceededException;
import com.allstudy.batch.client.GeminiTranslationClient.RawSenseTranslation;
import com.allstudy.batch.job.translation.TranslationModels.SenseTarget;
import com.allstudy.batch.job.translation.TranslationModels.SenseTranslationResult;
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

@Slf4j
@Component
@StepScope
public class SenseTranslationProcessor
        implements ItemProcessor<List<SenseTarget>, List<SenseTranslationResult>>, StepExecutionListener {

    private final GeminiTranslationClient geminiClient;
    private final TranslationQualityValidator validator;
    private final String targetLang;
    private JobExecution jobExecution;

    public SenseTranslationProcessor(
            GeminiTranslationClient geminiClient,
            TranslationQualityValidator validator,
            @Value("#{jobParameters['targetLang'] ?: 'ko'}") String targetLang) {
        this.geminiClient = geminiClient;
        this.validator = validator;
        this.targetLang = targetLang.trim().toLowerCase(Locale.ROOT);
    }

    @Override
    public void beforeStep(StepExecution stepExecution) {
        this.jobExecution = stepExecution.getJobExecution();
    }

    @Override
    public List<SenseTranslationResult> process(List<SenseTarget> batch) throws Exception {
        if (batch == null || batch.isEmpty()) return null;

        // 무료 티어 RPM 제한 보호용 딜레이
        Thread.sleep(1500);

        List<RawSenseTranslation> rawList;
        try {
            rawList = geminiClient.translateSenseBatch(batch, targetLang);
        } catch (QuotaExceededException e) {
            log.warn("[SenseTrProcessor] Gemini 무료 한도(429) 도달 — 안전 조기 종료합니다.");
            if (jobExecution != null) {
                jobExecution.getExecutionContext().put(TranslationModels.QUOTA_EXHAUSTED_KEY, Boolean.TRUE);
            }
            return null;
        }

        Map<Long, SenseTarget> targetMap = batch.stream()
                .collect(Collectors.toMap(SenseTarget::senseId, Function.identity(), (a, b) -> a));

        Set<Long> seenIds = new HashSet<>();
        List<SenseTranslationResult> passed = new ArrayList<>();

        for (RawSenseTranslation raw : rawList) {
            SenseTarget target = targetMap.get(raw.senseId());
            if (target == null || !seenIds.add(raw.senseId())) continue;

            if (!validator.isValidGloss(raw.glossText(), target.headword(), target.definitionOrigin(), targetLang)) {
                log.warn("[QualityGate] 의미 번역 탈락 - senseId={}, headword='{}', gloss='{}'",
                        target.senseId(), target.headword(), raw.glossText());
                continue;
            }

            String usageNote = validator.sanitizeUsageNote(raw.usageNote(), targetLang);

            String exampleTranslated = null;
            if (target.primarySentenceId() != null
                    && target.primaryExample() != null
                    && !target.primaryExample().isBlank()) {
                if (validator.isValidSentenceTranslation(raw.exampleKo(), target.primaryExample(), targetLang)) {
                    exampleTranslated = raw.exampleKo().trim();
                } else {
                    log.warn("[QualityGate] 대표 예문 번역 탈락(의미 번역은 유지) - senseId={}, sentenceId={}, translated='{}'",
                            target.senseId(), target.primarySentenceId(), raw.exampleKo());
                }
            }

            passed.add(new SenseTranslationResult(
                    target.senseId(),
                    targetLang,
                    raw.glossText().trim(),
                    usageNote,
                    target.primarySentenceId(),
                    exampleTranslated
            ));
        }

        log.info("[SenseTrProcessor] 의미 묶음 번역 완료 - 요청={}건, 품질통과={}건", batch.size(), passed.size());
        return passed.isEmpty() ? null : passed;
    }
}