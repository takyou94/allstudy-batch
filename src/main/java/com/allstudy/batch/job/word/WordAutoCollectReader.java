package com.allstudy.batch.job.word;

import com.allstudy.batch.client.DatamuseClient;
import com.allstudy.batch.common.HashNormalizer;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.infrastructure.item.ItemReader;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/**
 * [Job 1 Reader: Datamuse API 신규 단어 시드 읽기]
 * - 현재 topic에 이미 매핑된 단어만 제외(다른 주제에 있는 단어는 현재 주제에도 매핑 허용)
 * - 중복 없는 신규 영단어만 최대 maxWords건 읽어 Processor로 전달
 */
@Slf4j
@Component
@StepScope
public class WordAutoCollectReader implements ItemReader<DatamuseClient.WordSeed> {

    private final DatamuseClient datamuseClient;
    private final JdbcClient studyJdbc;
    private final String topicCode;
    private final int maxWords;
    private Iterator<DatamuseClient.WordSeed> iterator;

    public WordAutoCollectReader(
            DatamuseClient datamuseClient,
            @Qualifier("studyJdbcClient") JdbcClient studyJdbc,
            @Value("#{jobParameters['topic'] ?: 'travel'}") String topic,
            @Value("#{jobParameters['maxWords'] ?: 10}") int maxWords) {
        this.datamuseClient = datamuseClient;
        this.studyJdbc = studyJdbc;
        this.topicCode = HashNormalizer.normalizeWord(topic);
        this.maxWords = maxWords;
    }

    @Override
    public DatamuseClient.WordSeed read() {
        if (iterator == null) {
            Set<String> existingWords = loadExistingWordsByTopic();
            List<DatamuseClient.WordSeed> words = datamuseClient.fetchByTopic(topicCode, maxWords, existingWords);
            log.info("[WordReader] 신규 Datamuse 시드 수집 완료 - topic={}, 해당 주제 기수집 제외={}건, 신규={}건",
                    topicCode, existingWords.size(), words.size());
            iterator = words.iterator();
        }
        return iterator.hasNext() ? iterator.next() : null;
    }

    /** 현재 topicCode에 이미 ACTIVE 상태로 매핑된 영단어 목록만 조회 */
    private Set<String> loadExistingWordsByTopic() {
        List<String> existing = studyJdbc.sql("""
                SELECT DISTINCT l.normalized_headword
                FROM lexemes l
                JOIN word_senses ws
                  ON ws.lexeme_id = l.lexeme_id
                 AND ws.record_status = 'ACTIVE'
                JOIN sense_topics st
                  ON st.sense_id = ws.sense_id
                 AND st.is_active = TRUE
                JOIN topics t
                  ON t.topic_id = st.topic_id
                 AND t.record_status = 'ACTIVE'
                WHERE l.lang_code = 'en'
                  AND l.record_status = 'ACTIVE'
                  AND t.topic_code = :topicCode
                """)
                .param("topicCode", topicCode)
                .query(String.class)
                .list();
        return new HashSet<>(existing);
    }
}