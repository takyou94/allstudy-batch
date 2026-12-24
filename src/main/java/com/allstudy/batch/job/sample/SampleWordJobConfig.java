package com.allstudy.batch.job.sample;

import lombok.RequiredArgsConstructor;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.job.parameters.RunIdIncrementer;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@RequiredArgsConstructor
public class SampleWordJobConfig {

    private final SampleWordReader sampleWordReader;
    private final SampleWordProcessor sampleWordProcessor;
    private final SampleWordWriter sampleWordWriter;

    @Bean
    public Job sampleWordJob(JobRepository jobRepository, Step sampleWordStep) {
        return new JobBuilder("sampleWordJob", jobRepository)
                .incrementer(new RunIdIncrementer())
                .start(sampleWordStep)
                .build();
    }

    @Bean
    public Step sampleWordStep(JobRepository jobRepository) {
        return new StepBuilder("sampleWordStep", jobRepository)
                .<String, String>chunk(2)
                // 추후 DB 연결 시 .transactionManager(transactionManager) 추가
                .reader(sampleWordReader)
                .processor(sampleWordProcessor)
                .writer(sampleWordWriter)
                .build();
    }
}
