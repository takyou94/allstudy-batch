package com.allstudy.batch.job.translation;

import com.allstudy.batch.common.CommonJobExecutionListener;
import com.allstudy.batch.job.translation.TranslationModels.SenseTarget;
import com.allstudy.batch.job.translation.TranslationModels.SenseTranslationResult;
import com.allstudy.batch.job.translation.TranslationModels.SentenceTarget;
import com.allstudy.batch.job.translation.TranslationModels.SentenceTranslationResult;
import com.allstudy.batch.repository.translation.writer.TranslationWriterRepository;
import java.util.List;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.infrastructure.repeat.RepeatStatus;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * [Job 구성: translationFillJob]
 * - Step 0 (translationRegistryInitStep): 필수 파라미터 검증 및 etl_source_registry에 GEMINI_API 등록
 * - Step 1 (senseTranslationStep)       : 미번역 word_senses + 대표 예문 5건 단위 묶음 번역·적재
 * - Step 2 (sentenceTranslationStep)    : Step 1 이후 잔여 미번역 sentences 5건 단위 묶음 번역·적재
 */
@Configuration
@RequiredArgsConstructor
public class TranslationFillJobConfig {

    private final TranslationWriterRepository writerRepository;
    private final TranslationProgressListener translationProgressListener;

    private final SenseTranslationReader senseReader;
    private final SenseTranslationProcessor senseProcessor;
    private final SenseTranslationWriter senseWriter;

    private final SentenceTranslationReader sentenceReader;
    private final SentenceTranslationProcessor sentenceProcessor;
    private final SentenceTranslationWriter sentenceWriter;

    /** Step 0 -> Step 1 -> Step 2 순차 실행 Job 조립 */
    @Bean
    public Job translationFillJob(
            JobRepository jobRepository,
            CommonJobExecutionListener commonJobExecutionListener,
            Step translationRegistryInitStep,
            Step senseTranslationStep,
            Step sentenceTranslationStep) {
        return new JobBuilder("translationFillJob", jobRepository)
                .listener(commonJobExecutionListener)
                .listener(translationProgressListener)
                .start(translationRegistryInitStep)
                .next(senseTranslationStep)
                .next(sentenceTranslationStep)
                .build();
    }

    /** Step 0: 필수 파라미터(targetLang, maxItems) 검증 후 GEMINI_API 출처 보장 */
    @Bean
    public Step translationRegistryInitStep(
            JobRepository jobRepository,
            @Qualifier("batchTransactionManager") PlatformTransactionManager batchTx) {
        return new StepBuilder("translationRegistryInitStep", jobRepository)
                .tasklet((contribution, chunkContext) -> {
                    Map<String, Object> params = chunkContext.getStepContext().getJobParameters();
                    requireNonBlankParam(params, "targetLang");
                    requirePositiveIntParam(params, "maxItems");

                    writerRepository.upsertGeminiSourceRegistry();
                    return RepeatStatus.FINISHED;
                }, batchTx)
                .build();
    }

    /** Step 1: 1 Chunk = 1 API 호출(최대 5건) 단위로 즉시 커밋하여 중간 429 발생 시 기처리분 보존 */
    @Bean
    public Step senseTranslationStep(
            JobRepository jobRepository,
            @Qualifier("studyTransactionManager") PlatformTransactionManager studyTx) {
        return new StepBuilder("senseTranslationStep", jobRepository)
                .<List<SenseTarget>, List<SenseTranslationResult>>chunk(1)
                .transactionManager(studyTx)
                .reader(senseReader)
                .processor(senseProcessor)
                .writer(senseWriter)
                .listener(senseReader)
                .listener(senseProcessor)
                .build();
    }

    /** Step 2: Step 1 이후 잔여 미번역 예문을 1 API 호출(최대 5건) 단위로 번역·적재 */
    @Bean
    public Step sentenceTranslationStep(
            JobRepository jobRepository,
            @Qualifier("studyTransactionManager") PlatformTransactionManager studyTx) {
        return new StepBuilder("sentenceTranslationStep", jobRepository)
                .<List<SentenceTarget>, List<SentenceTranslationResult>>chunk(1)
                .transactionManager(studyTx)
                .reader(sentenceReader)
                .processor(sentenceProcessor)
                .writer(sentenceWriter)
                .listener(sentenceReader)
                .listener(sentenceProcessor)
                .build();
    }

    private void requireNonBlankParam(Map<String, Object> params, String key) {
        Object value = params.get(key);
        if (value == null || value.toString().isBlank()) {
            throw new IllegalArgumentException("[입력 필요] " + key + " 파라미터는 필수입니다.");
        }
    }

    private void requirePositiveIntParam(Map<String, Object> params, String key) {
        Object value = params.get(key);
        if (value == null || value.toString().isBlank()) {
            throw new IllegalArgumentException("[입력 필요] " + key + " 파라미터는 필수입니다.");
        }
        try {
            if (Integer.parseInt(value.toString().trim()) <= 0) {
                throw new IllegalArgumentException("[입력 오류] " + key + "는 1 이상이어야 합니다. 입력값=" + value);
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("[입력 오류] " + key + "는 숫자여야 합니다. 입력값=" + value);
        }
    }
}