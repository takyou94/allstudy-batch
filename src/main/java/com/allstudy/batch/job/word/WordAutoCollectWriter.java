package com.allstudy.batch.job.word;

import com.allstudy.batch.common.HashNormalizer;
import com.allstudy.batch.repository.word.writer.WordWriterRepository;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.infrastructure.item.Chunk;
import org.springframework.batch.infrastructure.item.ItemWriter;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

/**
 * [Job 1 Writer: 정제된 단어 번들을 DB에 순차 적재]
 * - 실제 SQL은 WordWriterRepository에 위임하고 적재 순서만 조율
 * - 1순위 대표 의미에 대해 Unsplash 이미지 수집 큐 자동 등록
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class WordAutoCollectWriter implements ItemWriter<CollectedWordBundle> {

    private final WordWriterRepository writerRepository;
    private final ObjectMapper objectMapper;

    /** Chunk 단위 단어 번들 적재: 원본 저장 -> 표제어 -> 발음/오디오 -> 의미/주제/예문 -> 이미지 큐 등록 */
    @Override
    public void write(Chunk<? extends CollectedWordBundle> chunk) {
        for (CollectedWordBundle item : chunk) {
            writerRepository.upsertRawDictSnapshot(
                    item.normalizedHeadword(), item.topicCode(), item.rawJson(), item.rawJsonHash());

            Long topicId = writerRepository.findTopicIdByCode(item.topicCode());
            Long lexemeId = writerRepository.upsertLexeme(
                    item.headword(), item.normalizedHeadword(), item.frequencyScore());

            Long audioMediaId = saveAudioIfPresent(item);
            if (item.phoneticText() != null || audioMediaId != null) {
                writerRepository.upsertPronunciation(
                        lexemeId, item.audioLocale(), item.phoneticText(), audioMediaId);
            }

            int order = 1;
            for (CollectedWordBundle.SenseItem sense : item.senses()) {
                Long senseId = writerRepository.upsertWordSense(
                        lexemeId, sense.partOfSpeech(), sense.senseHash(), order, sense.definitionOrigin());
                writerRepository.upsertSenseTopic(senseId, topicId);

                if (sense.exampleSentence() != null && !sense.exampleSentence().isBlank()) {
                    saveExampleSentence(senseId, item.headword(), sense.exampleSentence());
                }
                if (order == 1) {
                    enqueueUnsplashImageTask(senseId, item.headword(), item.topicCode());
                }
                order++;
            }

            log.info("[Writer] 단어·발음·예문 적재 & 이미지 큐 등록 완료: {} (lexemeId={})",
                    item.normalizedHeadword(), lexemeId);
        }
    }

    /** 오디오 URL이 존재하면 해시를 생성해 media_assets에 적재하고 media_id 반환 */
    private Long saveAudioIfPresent(CollectedWordBundle item) {
        if (item.audioUrl() == null) return null;
        String urlHash = HashNormalizer.sha256(item.audioUrl());
        return writerRepository.upsertAudioMedia(item.audioUrl(), urlHash, item.audioLocale());
    }

    /** 영문 예문 해시·단어수·하이라이트 어형을 계산해 sentences 및 sense_sentences 적재 */
    private void saveExampleSentence(Long senseId, String headword, String exampleContent) {
        String contentHash = HashNormalizer.sentenceHash(exampleContent);
        short wordCount = HashNormalizer.countWords(exampleContent);
        String matchedForm = HashNormalizer.findMatchedForm(exampleContent, headword);

        Long sentenceId = writerRepository.upsertExampleSentence(exampleContent, contentHash, wordCount);
        writerRepository.upsertSenseSentence(senseId, sentenceId, matchedForm);
    }

    /** 대표 의미(1순위)에 대해 단어+주제 문맥 기반 Unsplash 이미지 수집 큐 등록 */
    private void enqueueUnsplashImageTask(Long senseId, String headword, String topicCode) {
        String contextQuery = headword.equalsIgnoreCase(topicCode)
                ? headword
                : headword + " " + topicCode;
        String paramsJson = objectMapper.writeValueAsString(Map.of(
                "senseId", senseId,
                "query", contextQuery
        ));

        writerRepository.enqueueUnsplashImageTask(topicCode, "sense:" + senseId, paramsJson);
    }
}