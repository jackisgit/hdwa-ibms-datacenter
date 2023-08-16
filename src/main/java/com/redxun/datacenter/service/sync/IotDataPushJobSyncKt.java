package com.redxun.datacenter.service.sync;

import com.xxl.job.core.handler.IJobHandler;
import com.xxl.job.core.handler.annotation.XxlJob;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;


/**
 * @Description iot数据推送定时任务  5分钟1次  除冷源设备外的暖通空调设备
 * @Author liurs
 * @Date 2023/03/15 15:24
 */
@Slf4j
@Component
public class IotDataPushJobSyncKt extends IJobHandler {


    @Autowired
    private IotDataPushService iotDataPushService;


    @XxlJob("syncKt")
    @Override
    public void execute() throws Exception {
//        ExecutorService executor = Executors.newFixedThreadPool(2); // 创建拥有 5 个线程的线程池
//
//        CountDownLatch latch = new CountDownLatch(2); // 创建计数器，初始值为 5
//
//        List<String> list = new ArrayList<>();
//        for (int i = 0; i < 5; i++) {
//            executor.submit(() -> {
//                // 子线程处理任务
//                try {
//                    Thread.sleep(5000);
//                } catch (InterruptedException e) {
//                    throw new RuntimeException(e);
//                }
//                list.add("值"+executor.toString());
//                latch.countDown(); // 计数器减 1
//            });
//        }
//
//        System.out.println("等待前："+list.size());
//        try {
//            latch.await(); // 等待所有子线程的任务执行完毕
//        } catch (InterruptedException e) {
//            // 处理中断异常
//        }
//        System.out.println("等待后："+list.size());

        log.info("暖通空调定时任务执行");
        iotDataPushService.syncKt();
    }
}
