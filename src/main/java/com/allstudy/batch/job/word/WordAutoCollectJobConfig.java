package com.allstudy.batch.job.word;

import com.allstudy.batch.client.DatamuseClient;
import com.allstudy.batch.common.CommonJobExecutionListener;
import com.allstudy.batch.common.HashNormalizer;
import com.allstudy.batch.repository.word.reference.WordReferenceRepository;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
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
 * [Job 1 구성: wordAutoCollectJob]
 * - Step 0 (wordReferenceInitStep): 필수 파라미터 검증 및 DB 기준 데이터 준비
 * - Step 1 (wordAutoCollectStep)  : Datamuse -> Free Dictionary -> DB 적재
 */
@Slf4j
@Configuration
@RequiredArgsConstructor
public class WordAutoCollectJobConfig {

    private final WordReferenceRepository referenceRepository;
    private final WordAutoCollectReader reader;
    private final WordAutoCollectProcessor processor;
    private final WordAutoCollectWriter writer;

    @Bean
    public Job wordAutoCollectJob(
            JobRepository jobRepository,
            CommonJobExecutionListener commonJobExecutionListener,
            Step wordReferenceInitStep,
            Step wordAutoCollectStep) {
        return new JobBuilder("wordAutoCollectJob", jobRepository)
                .listener(commonJobExecutionListener)
                .start(wordReferenceInitStep)
                .next(wordAutoCollectStep)
                .build();
    }

    /** Step 0: 입력 파라미터 검증 후 기준 데이터(API 레지스트리, 언어, 주제) 준비 */
    @Bean
    public Step wordReferenceInitStep(
            JobRepository jobRepository,
            @Qualifier("studyTransactionManager") PlatformTransactionManager studyTx) {
        return new StepBuilder("wordReferenceInitStep", jobRepository)
                .tasklet((contribution, chunkContext) -> {
                    Map<String, Object> params = chunkContext.getStepContext().getJobParameters();

                    // 1) 필수 파라미터(topic, maxWords) 검증
                    String topicCode = requireTopicCode(params);
                    requirePositiveMaxWords(params);

                    // 2) 기준 마스터 데이터 보장
                    referenceRepository.ensureSourceRegistry();
                    referenceRepository.ensureBaseLanguages();

                    // 3) 주제 한글명 결정 (입력값 > DB 기존값 / 둘 다 없으면 즉시 실패)
                    String topicNameKo = resolveTopicNameKo(topicCode, getTrimmedParam(params, "topicNameKo"));
                    String topicNameEn = Character.toUpperCase(topicCode.charAt(0)) + topicCode.substring(1);

                    // 4) 주제 저장/갱신
                    referenceRepository.upsertTopic(topicCode, topicNameKo, topicNameEn);

                    log.info("[ReferenceInit] 주제 준비 완료 - topicCode={}, ko='{}', en='{}'",
                            topicCode, topicNameKo, topicNameEn);
                    return RepeatStatus.FINISHED;
                }, studyTx)
                .build();
    }

    /** Step 1: 5건 단위 Chunk로 단어 수집 -> 정제 -> DB 적재 */
    @Bean
    public Step wordAutoCollectStep(
            JobRepository jobRepository,
            @Qualifier("studyTransactionManager") PlatformTransactionManager studyTx) {
        return new StepBuilder("wordAutoCollectStep", jobRepository)
                .<DatamuseClient.WordSeed, CollectedWordBundle>chunk(5)
                .transactionManager(studyTx)
                .reader(reader)
                .processor(processor)
                .writer(writer)
                .build();
    }

    private String resolveTopicNameKo(String topicCode, String inputTopicKo) {
        if (!inputTopicKo.isBlank()) {
            return inputTopicKo;
        }
        return referenceRepository.findTopicNameKo(topicCode)
                .filter(name -> !name.isBlank())
                .orElseThrow(() -> new IllegalArgumentException(
                        "[입력 필요] DB에 없는 신규 주제('" + topicCode + "')는 topicNameKo(한글명)를 함께 입력해야 합니다."));
    }

    private String requireTopicCode(Map<String, Object> params) {
        String rawTopic = getTrimmedParam(params, "topic");
        if (rawTopic.isBlank()) {
            throw new IllegalArgumentException("[입력 필요] topic 파라미터는 필수입니다.");
        }
        String normalized = HashNormalizer.normalizeWord(rawTopic);
        if (normalized == null || normalized.isBlank()) {
            throw new IllegalArgumentException("[입력 오류] 유효한 topic 값을 입력해 주세요. 입력값=" + rawTopic);
        }
        return normalized;
    }

    private void requirePositiveMaxWords(Map<String, Object> params) {
        String raw = getTrimmedParam(params, "maxWords");
        if (raw.isBlank()) {
            throw new IllegalArgumentException("[입력 필요] maxWords 파라미터는 필수입니다.");
        }
        try {
            if (Integer.parseInt(raw) <= 0) {
                throw new IllegalArgumentException("[입력 오류] maxWords는 1 이상이어야 합니다. 입력값=" + raw);
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("[입력 오류] maxWords는 숫자여야 합니다. 입력값=" + raw);
        }
    }

    private String getTrimmedParam(Map<String, Object> params, String key) {
        Object value = params.get(key);
        return value != null ? value.toString().trim() : "";
    }
}