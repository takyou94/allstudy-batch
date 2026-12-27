package com.allstudy.batch.job.translation;

import com.allstudy.batch.job.translation.TranslationModels.SentenceTranslationResult;
import com.allstudy.batch.repository.translation.writer.TranslationWriterRepository;
import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.infrastructure.item.Chunk;
import org.springframework.batch.infrastructure.item.ItemWriter;
import org.springframework.stereotype.Component;

/**
 * [translationFillJob Step 2 Writer: 잔여 예문 번역 적재]
 * - 실제 SQL은 TranslationWriterRepository에 위임
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SentenceTranslationWriter implements ItemWriter<List<SentenceTranslationResult>> {

    private final TranslationWriterRepository writerRepository;

    /** 검증 완료된 잔여 예문 번역을 all_study DB에 UPSERT */
    @Override
    public void write(Chunk<? extends List<SentenceTranslationResult>> chunk) {
        int sentenceUpserts = 0;

        for (List<SentenceTranslationResult> batch : chunk) {
            for (SentenceTranslationResult item : batch) {
                sentenceUpserts += writerRepository.upsertSentenceTranslation(
                        item.sentenceId(),
                        item.targetLang(),
                        item.translatedText(),
                        TranslationModels.SOURCE_CODE
                );
            }
        }
        log.info("[SentenceTrWriter] DB 적재 완료 - 잔여 예문 번역 {}건", sentenceUpserts);
    }
}