package com.redxun.datacenter.service.sync;

import com.xxl.job.core.handler.IJobHandler;
import com.xxl.job.core.handler.annotation.XxlJob;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;


/**
 * @Description iot数据推送定时任务 15分钟1次 其他数据
 * @Author liurs
 * @Date 2023/03/15 15:24
 */
@Slf4j
@Component
public class IotDataPushJobSyncOther extends IJobHandler {

    @Autowired
    private IotDataPushService iotDataPushService;

    @XxlJob("syncOther")
    @Override
    public void execute() throws Exception {
        log.info("定时任务执行：其他数据推送DMP");
        iotDataPushService.syncOther();
    }
}
