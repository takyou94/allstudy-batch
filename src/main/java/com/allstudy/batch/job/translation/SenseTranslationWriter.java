package com.allstudy.batch.job.translation;

import com.allstudy.batch.job.translation.TranslationModels.SenseTranslationResult;
import com.allstudy.batch.repository.translation.writer.TranslationWriterRepository;
import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.infrastructure.item.Chunk;
import org.springframework.batch.infrastructure.item.ItemWriter;
import org.springframework.stereotype.Component;

/**
 * [translationFillJob Step 1 Writer: 의미 + 대표 예문 번역 적재]
 * - 실제 SQL은 TranslationWriterRepository에 위임하고 묶음 단위 적재 순서만 조율
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SenseTranslationWriter implements ItemWriter<List<SenseTranslationResult>> {

    private final TranslationWriterRepository writerRepository;

    /** 검증 완료된 의미 번역 및 동반 대표 예문 번역을 all_study DB에 UPSERT */
    @Override
    public void write(Chunk<? extends List<SenseTranslationResult>> chunk) {
        int senseUpserts = 0;
        int sentenceUpserts = 0;

        for (List<SenseTranslationResult> batch : chunk) {
            for (SenseTranslationResult item : batch) {
                senseUpserts += writerRepository.upsertSenseTranslation(
                        item.senseId(),
                        item.targetLang(),
                        item.glossText(),
                        item.usageNote(),
                        TranslationModels.SOURCE_CODE
                );

                if (item.primarySentenceId() != null && item.exampleTranslatedText() != null) {
                    sentenceUpserts += writerRepository.upsertSentenceTranslation(
                            item.primarySentenceId(),
                            item.targetLang(),
                            item.exampleTranslatedText(),
                            TranslationModels.SOURCE_CODE
                    );
                }
            }
        }
        log.info("[SenseTrWriter] DB 적재 완료 - 의미 번역 {}건, 동시 대표예문 번역 {}건",
                senseUpserts, sentenceUpserts);
    }
}