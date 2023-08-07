//package com.persagy.service.sync;
//
//import com.xxl.job.core.biz.model.ReturnT;
//import com.xxl.job.core.handler.IJobHandler;
//import com.xxl.job.core.handler.annotation.JobHandler;
//import lombok.extern.slf4j.Slf4j;
//import org.springframework.beans.factory.annotation.Autowired;
//import org.springframework.stereotype.Component;
//
//
///**
// * @Description 测试
// * @Author liurs
// * @Date 2023/03/15 15:24
// */
//@Slf4j
//@JobHandler("testJob")
//@Component
//public class TestJob extends IJobHandler {
//
//
//    @Autowired
//    private IotDataPushService iotDataPushService;
//
//    @Override
//    public ReturnT<String> execute(String s) throws Exception {
//        iotDataPushService.testJob(s);
//        return ReturnT.SUCCESS;
//    }
//
//}