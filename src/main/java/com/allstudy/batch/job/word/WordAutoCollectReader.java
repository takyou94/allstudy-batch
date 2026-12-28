package com.allstudy.batch.job.word;

import com.allstudy.batch.client.DatamuseClient;
import com.allstudy.batch.common.HashNormalizer;
import com.allstudy.batch.repository.word.reader.WordReaderRepository;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.infrastructure.item.ItemReader;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * [Job 1 Reader: 주제별 신규 단어 시드 조회]
 * - 현재 주제에 이미 적재된 원형·활용형을 제외하고 Datamuse에서 신규 후보 시드만 반환
 */
@Slf4j
@Component
@StepScope
public class WordAutoCollectReader implements ItemReader<DatamuseClient.WordSeed> {

    private final DatamuseClient datamuseClient;
    private final WordReaderRepository readerRepository;
    private final String topicCode;
    private final int maxWords;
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
    }

    @Override
    public DatamuseClient.WordSeed read() {
        if (iterator == null) {
            iterator = loadFreshSeeds().iterator();
        }
        return iterator.hasNext() ? iterator.next() : null;
    }

    private List<DatamuseClient.WordSeed> loadFreshSeeds() {
        Set<String> existingWords = readerRepository.findExistingWordsAndFormsByTopic(topicCode);

        List<DatamuseClient.WordSeed> freshSeeds =
                datamuseClient.fetchByTopic(topicCode, maxWords, existingWords);

        log.info("[WordReader] topic='{}' 기수집(원형+활용형)={}건 -> 신규 선별={}건 (요청 maxWords={})",
                topicCode, existingWords.size(), freshSeeds.size(), maxWords);
        return freshSeeds;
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