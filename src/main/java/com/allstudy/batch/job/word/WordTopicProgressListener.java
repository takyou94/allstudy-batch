package com.allstudy.batch.job.word;

import com.allstudy.batch.common.HashNormalizer;
import com.allstudy.batch.repository.word.progress.WordProgressRepository;
import com.allstudy.batch.repository.word.progress.WordProgressRepository.TopicProgress;
import java.util.Locale;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.job.parameters.JobParameter;
import org.springframework.batch.core.job.parameters.JobParameters;
import org.springframework.batch.core.listener.StepExecutionListener;
import org.springframework.batch.core.step.StepExecution;
import org.springframework.batch.infrastructure.item.ExecutionContext;
import org.springframework.stereotype.Component;

/**
 * [wordAutoCollectStep 종료 리스너]
 * - Step이 정상 COMPLETED일 때만 잔여 후보 수(remaining_candidate_count)와 collect_status를 갱신
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class WordTopicProgressListener implements StepExecutionListener {

    private final WordProgressRepository progressRepository;

    @Override
    public ExitStatus afterStep(StepExecution stepExecution) {
        try {
            if (stepExecution.getStatus() != BatchStatus.COMPLETED) {
                log.warn("[TopicProgress] Step 비정상 종료({})로 현황판 갱신을 건너뜁니다.",
                        stepExecution.getStatus());
                return stepExecution.getExitStatus();
            }

            ExecutionContext ctx = stepExecution.getExecutionContext();
            if (!ctx.containsKey(WordCollectContextKeys.DATAMUSE_POOL_SIZE)
                    || !ctx.containsKey(WordCollectContextKeys.INITIAL_REMAINING_COUNT)) {
                log.warn("[TopicProgress] Datamuse 메타데이터가 없어 현황판 갱신을 건너뜁니다.");
                return stepExecution.getExitStatus();
            }

            JobParameters params = stepExecution.getJobExecution().getJobParameters();

            String rawTopic = getTrimmedParam(params, "topic");
            if (rawTopic.isBlank()) {
                log.warn("[TopicProgress] topic 파라미터가 없어 현황판 갱신을 건너뜁니다.");
                return stepExecution.getExitStatus();
            }
            String topicCode = HashNormalizer.normalizeWord(rawTopic);

            String rawTargetLang = getTrimmedParam(params, "targetLang");
            String targetLang = rawTargetLang.isBlank()
                    ? WordCollectContextKeys.DEFAULT_TARGET_LANG
                    : rawTargetLang.toLowerCase(Locale.ROOT);

            int poolSize = ctx.getInt(WordCollectContextKeys.DATAMUSE_POOL_SIZE);
            int initialRemaining = ctx.getInt(WordCollectContextKeys.INITIAL_REMAINING_COUNT);

            int readCount = (int) stepExecution.getReadCount();
            int writtenCount = (int) stepExecution.getWriteCount();
            int skippedCount = (int) stepExecution.getFilterCount();
            int remainingAfter = Math.max(0, initialRemaining - (writtenCount + skippedCount));

            TopicProgress updated = progressRepository.updateCollectProgress(
                    topicCode,
                    poolSize,
                    remainingAfter,
                    readCount,
                    writtenCount,
                    skippedCount,
                    targetLang
            );

            String targetRaw = updated.targetWordCount() != null
                    ? String.valueOf(updated.targetWordCount())
                    : "UNLIMITED";
            String targetKo = updated.targetWordCount() != null
                    ? "목표 " + updated.targetWordCount() + "건"
                    : "목표 무제한";

            log.info("[TopicProgress] 수집 현황판 갱신 완료 - topic={}, collectStatus={}({}), collected={}/{}(누적 {}건/{}), remaining={}(잔여 후보 {}건), translateStatus={}({})",
                    updated.topicCode(),
                    updated.collectStatus(),
                    toCollectStatusKo(updated.collectStatus()),
                    updated.collectedWordCount(),
                    targetRaw,
                    updated.collectedWordCount(),
                    targetKo,
                    updated.remainingCandidateCount(),
                    updated.remainingCandidateCount(),
                    updated.translateStatus(),
                    toTranslateStatusKo(updated.translateStatus()));
        } catch (Exception e) {
            log.error("[TopicProgress] 현황판 갱신 중 오류 발생 (원본 Step 상태 유지)", e);
        }
        return stepExecution.getExitStatus();
    }

    private String getTrimmedParam(JobParameters params, String key) {
        JobParameter<?> parameter = params.getParameter(key);
        if (parameter == null || parameter.value() == null) {
            return "";
        }
        return parameter.value().toString().trim();
    }

    private String toCollectStatusKo(String status) {
        if (status == null) return "알 수 없음";
        return switch (status) {
            case "IN_PROGRESS" -> "수집 진행 중";
            case "TARGET_REACHED" -> "목표 수량 달성";
            case "EXHAUSTED" -> "후보 소진 완료";
            case "PAUSED" -> "일시 중지";
            default -> status;
        };
    }

    private String toTranslateStatusKo(String status) {
        if (status == null) return "알 수 없음";
        return switch (status) {
            case "PENDING" -> "번역 대기";
            case "COMPLETED" -> "번역 완료";
            default -> status;
        };
    }
}