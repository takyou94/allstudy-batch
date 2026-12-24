package com.allstudy.batch.job.sample;

import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.infrastructure.item.ItemProcessor;
import org.springframework.stereotype.Component;

import java.util.Locale;

@Slf4j
@Component
public class SampleWordProcessor implements ItemProcessor<String, String> {

    @Override
    public String process(String item) {
        String processed = "[ALL-STUDY WORD] " + item.toUpperCase();
        log.info("[Processor] 가공 완료: {} -> {}", item, processed);
        return processed;
    }
}
