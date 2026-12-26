package com.allstudy.batch.job.word;

import java.math.BigDecimal;
import java.util.List;

/**
 * [Job 1 정제 결과 전달 객체 (Processor -> Writer)]
 * - 외부 API에서 수집·정제된 한 단어의 표제어, 발음/오디오, 원본 JSON, 의미·예문 목록을 묶어 전달
 */
public record CollectedWordBundle(
        String topicCode,
        String headword,
        String normalizedHeadword,
        BigDecimal frequencyScore,
        String rawJson,
        String rawJsonHash,
        String phoneticText,
        String audioUrl,
        String audioLocale,
        List<SenseItem> senses
) {
    /** 단어의 개별 의미(품사 + 영영 뜻 + 중복 방지 해시 + 실사용 예문) */
    public record SenseItem(
            String partOfSpeech,
            String definitionOrigin,
            String senseHash,
            String exampleSentence
    ) {}
}
