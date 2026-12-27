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
 * - 현재 주제에 이미 적재된 원형 및 활용형(lexeme_forms)을 조회한 뒤,
 *   Datamuse API에서 이를 제외한 신규 후보 시드만 maxWords건 반환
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

    /** Datamuse 클라이언트, Reader 전용 Repository 및 Job 파라미터(topic, maxWords) 주입 */
    public WordAutoCollectReader(
            DatamuseClient datamuseClient,
            WordReaderRepository readerRepository,
            @Value("#{jobParameters['topic'] ?: 'travel'}") String topic,
            @Value("#{jobParameters['maxWords'] ?: 20}") int maxWords) {
        this.datamuseClient = datamuseClient;
        this.readerRepository = readerRepository;
        this.topicCode = HashNormalizer.normalizeWord(topic);
        this.maxWords = Math.max(maxWords, 1);
    }

    /** 최초 호출 시 기수집 단어를 제외한 신규 시드 목록을 로드하고 1건씩 순차 반환 */
    @Override
    public DatamuseClient.WordSeed read() {
        if (iterator == null) {
            List<DatamuseClient.WordSeed> freshSeeds = loadFreshSeeds();
            iterator = freshSeeds.iterator();
        }
        return iterator.hasNext() ? iterator.next() : null;
    }

    /** DB 기수집 원형·활용형을 제외하고 요청 건수(maxWords)만큼 신규 후보 시드 추출 */
    private List<DatamuseClient.WordSeed> loadFreshSeeds() {
        Set<String> existingWords = readerRepository.findExistingWordsAndFormsByTopic(
                topicCode, WordAutoCollectProcessor.PRESERVED_ING_NOUNS);

        List<DatamuseClient.WordSeed> freshSeeds =
                datamuseClient.fetchByTopic(topicCode, maxWords, existingWords);

        log.info("[WordReader] topic='{}' 기수집(원형+활용형)={}건 -> 신규 선별={}건 (요청 maxWords={})",
                topicCode, existingWords.size(), freshSeeds.size(), maxWords);
        return freshSeeds;
    }
}