package com.allstudy.batch.job.translation;

import com.allstudy.batch.common.HashNormalizer;
import com.allstudy.batch.repository.word.progress.WordProgressRepository;
import com.allstudy.batch.repository.word.progress.WordProgressRepository.StudyTopicStats;
import java.util.List;
import java.util.Locale;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.listener.JobExecutionListener;
import org.springframework.stereotype.Component;

/**
 * [translationFillJob 종료 리스너]
 * - 지정된 topic(미지정 시 전체 ACTIVE 주제)의 미번역 의미·예문 수와 translate_status를 갱신
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class TranslationProgressListener implements JobExecutionListener {

    private final WordProgressRepository progressRepository;

    @Override
    public void afterJob(JobExecution jobExecution) {
        try {
            String rawTargetLang = jobExecution.getJobParameters().getString("targetLang");
            if (rawTargetLang == null || rawTargetLang.isBlank()) {
                log.warn("[TranslationProgress] targetLang 파라미터가 없어 번역 현황 갱신을 건너뜁니다.");
                return;
            }
            String targetLang = rawTargetLang.trim().toLowerCase(Locale.ROOT);

            String rawTopic = jobExecution.getJobParameters().getString("topic");
            List<String> targetTopics = (rawTopic == null || rawTopic.isBlank())
                    ? progressRepository.findAllActiveTopicCodes()
                    : List.of(HashNormalizer.normalizeWord(rawTopic));

            for (String topicCode : targetTopics) {
                if (!progressRepository.existsActiveTopic(topicCode)) {
                    log.warn("[TranslationProgress] DB에 없는 주제('{}')는 현황판 갱신을 건너뜁니다.", topicCode);
                    continue;
                }
                StudyTopicStats stats = progressRepository.updateTranslateProgress(topicCode, targetLang);
                log.info("[TranslationProgress] 번역 현황 갱신 완료 - topic={}, lang={}, untranslatedSenses={}, untranslatedExamples={}",
                        topicCode, targetLang, stats.untranslatedSenses(), stats.untranslatedExamples());
            }
        } catch (Exception e) {
            log.error("[TranslationProgress] 번역 현황 갱신 중 오류 발생 (원본 Job 상태 유지)", e);
        }
    }
}