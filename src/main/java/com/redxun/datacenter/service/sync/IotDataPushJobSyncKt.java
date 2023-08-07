package com.redxun.datacenter.service.sync;

import com.xxl.job.core.biz.model.ReturnT;
import com.xxl.job.core.handler.IJobHandler;
import com.xxl.job.core.handler.annotation.XxlJob;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;


/**
 * @Description iot数据推送定时任务  5分钟1次  除冷源设备外的暖通空调设备
 * @Author liurs
 * @Date 2023/03/15 15:24
 */
@Slf4j
@Component
public class IotDataPushJobSyncKt extends IJobHandler {


//    @Autowired
//    private IotDataPushService iotDataPushService;

    @XxlJob("syncKt")
    @Override
    public void execute() throws Exception {
        log.info("暖通空调定时任务执行");
    }
}
