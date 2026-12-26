package com.allstudy.batch.job.translation;

import com.allstudy.batch.common.CommonJobExecutionListener;
import com.allstudy.batch.job.translation.TranslationModels.SenseTarget;
import com.allstudy.batch.job.translation.TranslationModels.SenseTranslationResult;
import com.allstudy.batch.job.translation.TranslationModels.SentenceTarget;
import com.allstudy.batch.job.translation.TranslationModels.SentenceTranslationResult;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.listener.StepExecutionListener;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.infrastructure.repeat.RepeatStatus;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * [Job 구성: translationFillJob]
 * - Step 0 (translationRegistryInitStep): etl_source_registry에 GEMINI_API 자동 등록
 * - Step 1 (senseTranslationStep)       : 미번역 word_senses + 대표 예문 5건 단위 묶음 번역·적재
 * - Step 2 (sentenceTranslationStep)    : Step 1 이후 잔여 미번역 sentences 5건 단위 묶음 번역·적재
 */
@Configuration
@RequiredArgsConstructor
public class TranslationFillJobConfig {

    private final SenseTranslationReader senseReader;
    private final SenseTranslationProcessor senseProcessor;
    private final SenseTranslationWriter senseWriter;

    private final SentenceTranslationReader sentenceReader;
    private final SentenceTranslationProcessor sentenceProcessor;
    private final SentenceTranslationWriter sentenceWriter;

    @Bean
    public Job translationFillJob(
            JobRepository jobRepository,
            CommonJobExecutionListener commonJobExecutionListener,
            Step translationRegistryInitStep,
            Step senseTranslationStep,
            Step sentenceTranslationStep) {
        return new JobBuilder("translationFillJob", jobRepository)
                .listener(commonJobExecutionListener)
                .start(translationRegistryInitStep)
                .next(senseTranslationStep)
                .next(sentenceTranslationStep)
                .build();
    }

    @Bean
    public Step translationRegistryInitStep(
            JobRepository jobRepository,
            @Qualifier("batchTransactionManager") PlatformTransactionManager batchTx,
            @Qualifier("batchJdbcClient") JdbcClient batchJdbc) {
        return new StepBuilder("translationRegistryInitStep", jobRepository)
                .tasklet((contribution, chunkContext) -> {
                    batchJdbc.sql("""
                            INSERT INTO etl_source_registry (
                                source_code, source_name, base_url, license_policy, is_enabled
                            ) VALUES (
                                'GEMINI_API', 'Google Gemini API', 'https://generativelanguage.googleapis.com', 'GOOGLE_AI_TERMS', TRUE
                            )
                            ON CONFLICT (source_code) DO NOTHING
                            """).update();
                    return RepeatStatus.FINISHED;
                }, batchTx)
                .build();
    }

    /** 1 Chunk = 1 API 호출(최대 5건) 단위로 즉시 커밋하여 중간 429 발생 시 기처리분 보존 */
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
                .listener((StepExecutionListener) senseReader)
                .listener((StepExecutionListener) senseProcessor)
                .build();
    }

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
                .listener((StepExecutionListener) sentenceReader)
                .listener((StepExecutionListener) sentenceProcessor)
                .build();
    }
}