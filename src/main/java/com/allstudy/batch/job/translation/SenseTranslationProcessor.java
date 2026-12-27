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

/**
 * [translationFillJob Step 1 Processor: 의미 + 대표 예문 묶음 번역 및 품질 검증]
 * - 최대 5건씩 Gemini API 호출 -> 핵심 뜻·뉘앙스 팁·대표 예문 번역 품질 게이트 통과분만 Writer로 전달
 */
@Slf4j
@Component
@StepScope
public class SenseTranslationProcessor
        implements ItemProcessor<List<SenseTarget>, List<SenseTranslationResult>>, StepExecutionListener {

    private final GeminiTranslationClient geminiClient;
    private final TranslationQualityValidator validator;
    private final String targetLang;
    private JobExecution jobExecution;

    /** 외부 API 클라이언트·품질 검증기 주입 및 대상 언어 코드 초기화 */
    public SenseTranslationProcessor(
            GeminiTranslationClient geminiClient,
            TranslationQualityValidator validator,
            @Value("#{jobParameters['targetLang'] ?: 'ko'}") String targetLang) {
        this.geminiClient = geminiClient;
        this.validator = validator;
        this.targetLang = (targetLang == null || targetLang.isBlank())
                ? "ko"
                : targetLang.trim().toLowerCase(Locale.ROOT);
    }

    /** Step 시작 시 429 한도 상태 공유를 위한 JobExecution 보관 */
    @Override
    public void beforeStep(StepExecution stepExecution) {
        this.jobExecution = stepExecution.getJobExecution();
    }

    /** 의미 묶음을 Gemini API로 번역하고 품질 검증을 통과한 항목만 반환 (429 도달 시 안전 조기 종료) */
    @Override
    public List<SenseTranslationResult> process(List<SenseTarget> batch) throws Exception {
        if (batch == null || batch.isEmpty()) return null;

        // 무료 티어 분당 요청 한도 보호용 간격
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

            String cleanUsageNote = validator.sanitizeUsageNote(raw.usageNote(), targetLang);
            String validExample = resolveValidExample(target, raw.exampleKo());

            passed.add(new SenseTranslationResult(
                    target.senseId(),
                    targetLang,
                    raw.glossText().trim(),
                    cleanUsageNote,
                    validExample != null ? target.primarySentenceId() : null,
                    validExample
            ));
        }

        log.info("[SenseTrProcessor] 의미 묶음 번역 완료 - 요청={}건, 품질통과={}건", batch.size(), passed.size());
        return passed.isEmpty() ? null : passed;
    }

    /** 대표 예문 원문이 존재할 때 번역 결과의 품질을 검증해 통과 시 반환 */
    private String resolveValidExample(SenseTarget target, String rawExampleTranslation) {
        if (target.primarySentenceId() == null
                || target.primaryExample() == null
                || target.primaryExample().isBlank()) {
            return null;
        }

        if (!validator.isValidSentenceTranslation(rawExampleTranslation, target.primaryExample(), targetLang)) {
            if (rawExampleTranslation != null && !rawExampleTranslation.isBlank()) {
                log.warn("[QualityGate] 대표 예문 번역 탈락 - sentenceId={}, translated='{}'",
                        target.primarySentenceId(), rawExampleTranslation);
            }
            return null;
        }
        return rawExampleTranslation.trim();
    }
}