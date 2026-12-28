package com.allstudy.batch.job.word;

import com.allstudy.batch.client.DatamuseClient;
import com.allstudy.batch.client.DatamuseClient.DatamuseFetchResult;
import com.allstudy.batch.common.HashNormalizer;
import com.allstudy.batch.repository.word.reader.WordReaderRepository;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.listener.StepExecutionListener;
import org.springframework.batch.core.step.StepExecution;
import org.springframework.batch.infrastructure.item.ItemReader;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * [Job 1 Reader: 주제별 신규 단어 시드 조회 + 버퍼 순회]
 * - 기수집(원형+활용형)과 스킵 이력(GLOBAL+TOPIC)을 모두 제외한 신규 후보를 maxAttempts만큼 확보
 * - 실제 DB 적재 건수(writeCount)가 maxWords에 도달하면 즉시 null을 반환해 정상 종료
 */
@Slf4j
@Component
@StepScope
public class WordAutoCollectReader implements ItemReader<DatamuseClient.WordSeed>, StepExecutionListener {

    private static final int MAX_ATTEMPT_CAP = 50;

    private final DatamuseClient datamuseClient;
    private final WordReaderRepository readerRepository;
    private final String topicCode;
    private final int maxWords;
    private final int maxAttempts;

    private StepExecution stepExecution;
    private Iterator<DatamuseClient.WordSeed> iterator;

    public WordAutoCollectReader(
            DatamuseClient datamuseClient,
            WordReaderRepository readerRepository,
            @Value("#{jobParameters['topic']}") String topic,
            @Value("#{jobParameters['maxWords']}") Object rawMaxWords) {
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("[입력 필요] topic 파라미터는 필수입니다.");
        }
        this.datamuseClient = datamuseClient;
        this.readerRepository = readerRepository;
        this.topicCode = HashNormalizer.normalizeWord(topic);
        this.maxWords = parsePositiveInt(rawMaxWords, "maxWords");
        this.maxAttempts = Math.min(this.maxWords * 5, MAX_ATTEMPT_CAP);
    }

    @Override
    public void beforeStep(StepExecution stepExecution) {
        this.stepExecution = stepExecution;
    }

    @Override
    public DatamuseClient.WordSeed read() {
        if (stepExecution != null && stepExecution.getWriteCount() >= maxWords) {
            log.info("[WordReader] 목표 신규 적재 건수(maxWords={}) 도달로 수집 종료 (총 시도={}건)",
                    maxWords, stepExecution.getReadCount());
            return null;
        }
        if (iterator == null) {
            iterator = loadFreshSeeds().iterator();
        }
        return iterator.hasNext() ? iterator.next() : null;
    }

    private List<DatamuseClient.WordSeed> loadFreshSeeds() {
        Set<String> existingWords = readerRepository.findExistingWordsAndFormsByTopic(topicCode);
        Set<String> skippedWords = readerRepository.findSkippedWordsForTopic(topicCode);

        Set<String> excluded = new HashSet<>(existingWords.size() + skippedWords.size());
        excluded.addAll(existingWords);
        excluded.addAll(skippedWords);

        DatamuseFetchResult result = datamuseClient.fetchByTopicWithMeta(topicCode, maxAttempts, excluded);

        if (stepExecution != null) {
            stepExecution.getExecutionContext().putInt(
                    WordCollectContextKeys.DATAMUSE_POOL_SIZE, result.poolSize());
            stepExecution.getExecutionContext().putInt(
                    WordCollectContextKeys.INITIAL_REMAINING_COUNT, result.remainingCount());
        }

        log.info("[WordReader] topic='{}' 제외(기수집 {} + 스킵 {} = 통합 {}건) | 풀={}건, 잔여={}건 -> 버퍼={}건 (목표 maxWords={}, 시도상한={})",
                topicCode, existingWords.size(), skippedWords.size(), excluded.size(),
                result.poolSize(), result.remainingCount(), result.candidates().size(), maxWords, maxAttempts);
        return result.candidates();
    }

    private int parsePositiveInt(Object rawValue, String paramName) {
        if (rawValue == null || rawValue.toString().isBlank()) {
            throw new IllegalArgumentException("[입력 필요] " + paramName + " 파라미터는 필수입니다.");
        }
        try {
            int value = Integer.parseInt(rawValue.toString().trim());
            if (value <= 0) {
                throw new IllegalArgumentException("[입력 오류] " + paramName + "는 1 이상이어야 합니다. 입력값=" + rawValue);
            }
            return value;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("[입력 오류] " + paramName + "는 숫자여야 합니다. 입력값=" + rawValue);
        }
    }
}