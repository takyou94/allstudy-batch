package com.allstudy.batch.job.word;

import com.allstudy.batch.common.HashNormalizer;
import com.allstudy.batch.repository.word.progress.WordProgressRepository;
import com.allstudy.batch.repository.word.progress.WordProgressRepository.TopicProgress;
import java.util.Locale;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.ExitStatus;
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

            String rawTopic = stepExecution.getJobParameters().getString("topic");
            if (rawTopic == null || rawTopic.isBlank()) {
                log.warn("[TopicProgress] topic 파라미터가 없어 현황판 갱신을 건너뜁니다.");
                return stepExecution.getExitStatus();
            }
            String topicCode = HashNormalizer.normalizeWord(rawTopic);

            String rawTargetLang = stepExecution.getJobParameters().getString("targetLang");
            String targetLang = (rawTargetLang == null || rawTargetLang.isBlank())
                    ? WordCollectContextKeys.DEFAULT_TARGET_LANG
                    : rawTargetLang.trim().toLowerCase(Locale.ROOT);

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

            log.info("[TopicProgress] 수집 현황판 갱신 완료 - topic={}, collectStatus={}, collected={}/{}, remaining={}, translateStatus={}",
                    updated.topicCode(),
                    updated.collectStatus(),
                    updated.collectedWordCount(),
                    updated.targetWordCount() != null ? updated.targetWordCount() : "UNLIMITED",
                    updated.remainingCandidateCount(),
                    updated.translateStatus());
        } catch (Exception e) {
            log.error("[TopicProgress] 현황판 갱신 중 오류 발생 (원본 Step 상태 유지)", e);
        }
        return stepExecution.getExitStatus();
    }
}