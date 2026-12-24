package com.allstudy.batch;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class AllstudyBatchApplication {

    public static void main(String[] args) {
        int exitCode = SpringApplication.exit(
                SpringApplication.run(AllstudyBatchApplication.class, args)
        );
        System.exit(exitCode);
    }
}