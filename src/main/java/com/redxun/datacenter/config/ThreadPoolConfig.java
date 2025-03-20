package com.redxun.datacenter.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableAsync;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * 线程池配置类
 *
 * @author chenxin
 * @since 2023-06-16
 */
@Configuration
@EnableAsync
public class ThreadPoolConfig {


    @Bean(name = "dmpThreadPoolExecutorLy")
    public ThreadPoolExecutor dmpThreadPoolExecutorLy() {
        return new ThreadPoolExecutor(4, 8, 60L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(100), new ThreadPoolExecutor.CallerRunsPolicy());
    }

    @Bean(name = "dmpThreadPoolExecutorKt")
    public ThreadPoolExecutor dmpThreadPoolExecutorKt() {
        return new ThreadPoolExecutor(4, 8, 60L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(100), new ThreadPoolExecutor.CallerRunsPolicy());
    }


    @Bean(name = "dmpThreadPoolExecutorZm")
    public ThreadPoolExecutor dmpThreadPoolExecutorZm() {
        return new ThreadPoolExecutor(4, 8, 60L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(100), new ThreadPoolExecutor.CallerRunsPolicy());
    }


    @Bean(name = "dmpThreadPoolExecutorOther")
    public ThreadPoolExecutor dmpThreadPoolExecutorOther() {
        return new ThreadPoolExecutor(4, 8, 60L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(100), new ThreadPoolExecutor.CallerRunsPolicy());
    }




    @Bean(name = "dmpThreadPoolExecutor")
    public ThreadPoolExecutor threadPoolExecutor() {
        return new ThreadPoolExecutor(4, 8, 60L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(1000), new ThreadPoolExecutor.CallerRunsPolicy());
    }


    @Bean(name = "logThreadPoolExecutor")
    public ThreadPoolExecutor logThreadPoolExecutor() {
        return new ThreadPoolExecutor(10, 16, 300L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(10000), new ThreadPoolExecutor.CallerRunsPolicy());
    }

    @Bean(name = "pushDmpThreadPoolExecutorLy")
    public ThreadPoolExecutor pushDmpThreadPoolExecutorLy() {
        return new ThreadPoolExecutor(30, 60, 120L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(30000), new ThreadPoolExecutor.CallerRunsPolicy());
    }


    @Bean(name = "pushDmpThreadPoolExecutorKt")
    public ThreadPoolExecutor pushDmpThreadPoolExecutorKt() {
        return new ThreadPoolExecutor(20, 40, 120L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(30000), new ThreadPoolExecutor.CallerRunsPolicy());
    }


    @Bean(name = "pushDmpThreadPoolExecutorZm")
    public ThreadPoolExecutor pushDmpThreadPoolExecutorZm() {
        return new ThreadPoolExecutor(20, 40, 120L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(30000), new ThreadPoolExecutor.CallerRunsPolicy());
    }


    @Bean(name = "pushDmpThreadPoolExecutorOther")
    public ThreadPoolExecutor pushDmpThreadPoolExecutorOther() {
        return new ThreadPoolExecutor(20, 40, 120L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(30000), new ThreadPoolExecutor.CallerRunsPolicy());
    }


    @Bean(name = "pushDmpThreadPoolExecutorXt")
    public ThreadPoolExecutor pushDmpThreadPoolExecutorXt() {
        return new ThreadPoolExecutor(4, 8, 60L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(10000), new ThreadPoolExecutor.CallerRunsPolicy());
    }


}