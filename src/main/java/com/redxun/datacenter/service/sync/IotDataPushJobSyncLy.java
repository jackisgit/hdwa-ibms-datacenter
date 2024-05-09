package com.redxun.datacenter.service.sync;

import com.xxl.job.core.handler.IJobHandler;
import com.xxl.job.core.handler.annotation.XxlJob;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;


/**
 * @Description iot数据推送定时任务 1分钟1次 冷源
 * @Author liurs
 * @Date 2023/03/15 15:24
 */
@Slf4j
@Component
public class IotDataPushJobSyncLy extends IJobHandler {

    @Autowired
    private IotDataPushService iotDataPushService;

    @XxlJob("syncLy")
    @Override
    public void execute() throws Exception {
        log.info("定时任务执行：冷源数据推送DMP");
        iotDataPushService.syncLy();
    }

}
