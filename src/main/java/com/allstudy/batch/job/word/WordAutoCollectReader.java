package com.allstudy.batch.job.word;

import com.allstudy.batch.client.DatamuseClient;
import java.util.Iterator;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.infrastructure.item.ItemReader;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * [Job 1 Reader: Datamuse API 단어 시드 읽기]
 * - Job 파라미터(topic, maxWords)를 받아 최초 read() 시점에 Datamuse API를 호출
 * - 조회된 영단어 시드를 1건씩 Processor로 전달 (더 이상 없으면 null 반환하여 Step 종료)
 */
@Slf4j
@Component
@StepScope
public class WordAutoCollectReader implements ItemReader<DatamuseClient.WordSeed> {

    private final DatamuseClient datamuseClient;
    private final String topic;
    private final int maxWords;
    private Iterator<DatamuseClient.WordSeed> iterator;

    public WordAutoCollectReader(
            DatamuseClient datamuseClient,
            @Value("#{jobParameters['topic'] ?: 'travel'}") String topic,
            @Value("#{jobParameters['maxWords'] ?: 10}") int maxWords) {
        this.datamuseClient = datamuseClient;
        this.topic = topic;
        this.maxWords = maxWords;
    }

    @Override
    public DatamuseClient.WordSeed read() {
        if (iterator == null) {
            List<DatamuseClient.WordSeed> words = datamuseClient.fetchByTopic(topic, maxWords);
            log.info("[WordReader] Datamuse 시드 수집 완료 - topic={}, 건수={}", topic, words.size());
            iterator = words.iterator();
        }
        return iterator.hasNext() ? iterator.next() : null;
    }
}