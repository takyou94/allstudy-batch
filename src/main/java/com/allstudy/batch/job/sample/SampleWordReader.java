package com.allstudy.batch.job.sample;

import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.infrastructure.item.ItemReader;
import org.springframework.stereotype.Component;

import java.util.List;

@Slf4j
@Component
public class SampleWordReader implements ItemReader<String>{

    private int currentIndex = 0;
    private final List<String> sampleWords = List.of(
            "apple", "study", "coffee", "travel", "future"
    );

    @Override
    public String read() {

        if (currentIndex >= sampleWords.size()) {
            log.info("[Reader] 모든 샘플 데이터 읽기 완료 (총 {}건", sampleWords.size());
            return null;
        }

        String word = sampleWords.get(currentIndex++);
        log.info("[Reader] 읽은 단어 ({}/{}): {}", currentIndex, sampleWords.size(), word);
        return word;
    }
}
