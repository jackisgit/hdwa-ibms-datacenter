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
// * @Description iot数据推送定时任务 5分钟1次  照明回路，控制模块，照明场景
// * @Author liurs
// * @Date 2023/03/15 15:24
// */
//@Slf4j
//@JobHandler("syncZm")
//@Component
//public class IotDataPushJobSyncZm extends IJobHandler {
//
//
//    @Autowired
//    private IotDataPushService iotDataPushService;
//
//    @Override
//    public ReturnT<String> execute(String s) throws Exception {
//        iotDataPushService.syncZm();
//        return ReturnT.SUCCESS;
//    }
//
//}
