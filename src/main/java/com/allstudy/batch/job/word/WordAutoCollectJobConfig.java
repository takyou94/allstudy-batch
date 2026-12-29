package com.allstudy.batch.job.word;

import com.allstudy.batch.client.DatamuseClient;
import com.allstudy.batch.common.CommonJobExecutionListener;
import com.allstudy.batch.common.HashNormalizer;
import com.allstudy.batch.repository.word.progress.WordProgressRepository;
import com.allstudy.batch.repository.word.progress.WordProgressRepository.TopicProgress;
import com.allstudy.batch.repository.word.reference.WordReferenceRepository;
import java.util.Set;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.job.parameters.JobParameter;
import org.springframework.batch.core.job.parameters.JobParameters;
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
 * - Step 0 (wordReferenceInitStep): 필수 파라미터 검증, DB 기준 데이터 준비, 완료 주제 조기 차단
 * - Step 1 (wordAutoCollectStep)  : Datamuse -> Free Dictionary -> DB 적재 -> 현황판 갱신
 */
@Slf4j
@Configuration
@RequiredArgsConstructor
public class WordAutoCollectJobConfig {

    private static final Set<String> DONE_STATUSES = Set.of("TARGET_REACHED", "EXHAUSTED", "PAUSED");

    private final WordReferenceRepository referenceRepository;
    private final WordProgressRepository progressRepository;
    private final WordTopicProgressListener topicProgressListener;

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
                .on(WordCollectContextKeys.SKIP_COLLECT_EXIT_CODE).end()
                .from(wordReferenceInitStep)
                .on("COMPLETED").to(wordAutoCollectStep)
                .from(wordReferenceInitStep)
                .on("*").fail()
                .end()
                .build();
    }

    /** Step 0: 입력 파라미터 검증 후 기준 데이터 준비 및 완료 주제 조기 차단 */
    @Bean
    public Step wordReferenceInitStep(
            JobRepository jobRepository,
            @Qualifier("studyTransactionManager") PlatformTransactionManager studyTx) {
        return new StepBuilder("wordReferenceInitStep", jobRepository)
                .tasklet((contribution, chunkContext) -> {
                    JobParameters params = contribution.getStepExecution().getJobParameters();

                    // 1) 필수 파라미터(topic, maxWords) 검증
                    String topicCode = requireTopicCode(params);
                    requirePositiveMaxWords(params);

                    // 2) 기준 마스터 데이터 보장
                    referenceRepository.ensureSourceRegistry();
                    referenceRepository.ensureBaseLanguages();

                    // 3) 주제 한글명 결정 (입력값 > DB 기존값 / 둘 다 없으면 즉시 실패)
                    String topicNameKo = resolveTopicNameKo(topicCode, getTrimmedParam(params, "topicNameKo"));
                    String topicNameEn = Character.toUpperCase(topicCode.charAt(0)) + topicCode.substring(1);

                    // 4) 주제 저장/갱신 및 현황판 행 보장
                    referenceRepository.upsertTopic(topicCode, topicNameKo, topicNameEn);
                    progressRepository.ensureTopicProgress(topicCode);

                    // 5) 이미 완료/일시중지된 주제는 force=true가 아니면 외부 API 호출 없이 조기 종료
                    boolean force = "true".equalsIgnoreCase(getTrimmedParam(params, "force"));
                    TopicProgress progress = progressRepository.findTopicProgress(topicCode).orElse(null);
                    if (!force && progress != null && DONE_STATUSES.contains(progress.collectStatus())) {
                        log.info("[ReferenceInit] topic='{}' 수집 상태={} (수집={}/{}, 잔여={}) -> force=true 미지정으로 수집을 건너뜁니다.",
                                topicCode,
                                progress.collectStatus(),
                                progress.collectedWordCount(),
                                progress.targetWordCount() != null ? progress.targetWordCount() : "UNLIMITED",
                                progress.remainingCandidateCount());
                        contribution.setExitStatus(new ExitStatus(WordCollectContextKeys.SKIP_COLLECT_EXIT_CODE));
                        return RepeatStatus.FINISHED;
                    }

                    log.info("[ReferenceInit] 주제 준비 완료 - topicCode={}, ko='{}', en='{}', force={}",
                            topicCode, topicNameKo, topicNameEn, force);
                    return RepeatStatus.FINISHED;
                }, studyTx)
                .build();
    }

    /** Step 1: 1건 단위 Chunk로 수집 -> 정제 -> DB 적재 (maxWords 적재 달성 즉시 Reader 중단) */
    @Bean
    public Step wordAutoCollectStep(
            JobRepository jobRepository,
            @Qualifier("studyTransactionManager") PlatformTransactionManager studyTx) {
        return new StepBuilder("wordAutoCollectStep", jobRepository)
                .<DatamuseClient.WordSeed, CollectedWordBundle>chunk(1)
                .transactionManager(studyTx)
                .reader(reader)
                .processor(processor)
                .writer(writer)
                .listener(reader)
                .listener(topicProgressListener)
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

    private String requireTopicCode(JobParameters params) {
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

    private void requirePositiveMaxWords(JobParameters params) {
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

    private String getTrimmedParam(JobParameters params, String key) {
        JobParameter<?> parameter = params.getParameter(key);
        if (parameter == null || parameter.value() == null) {
            return "";
        }
        return parameter.value().toString().trim();
    }
}