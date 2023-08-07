//package com.redxun.datacenter.service.sync;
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
// * @Description iot数据推送定时任务 1分钟1次 冷源
// * @Author liurs
// * @Date 2023/03/15 15:24
// */
//@Slf4j
//@JobHandler("syncLy")
//@Component
//public class IotDataPushJobSyncLy  extends IJobHandler {
//
//
//    @Autowired
//    private IotDataPushService iotDataPushService;
//
//    @Override
//    public ReturnT<String> execute(String s) throws Exception {
//        iotDataPushService.syncLy();
//        return ReturnT.SUCCESS;
//    }
//
//}
