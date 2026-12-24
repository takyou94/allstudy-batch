package com.allstudy.batch.job.sample;

import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.infrastructure.item.Chunk;
import org.springframework.batch.infrastructure.item.ItemWriter;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class SampleWordWriter implements ItemWriter<String> {

    @Override
    public void write(Chunk<? extends String> chunk) {
        log.info("[Writer] ===== Chunk 쓰기 시작 ({}건) =====", chunk.size());
        for (String item : chunk) {
            log.info("[Writer] 적재(시뮬레이션): {}", item);
        }
        log.info("[Writer] ===== Chunk 쓰기 완료 =====");
    }
}
