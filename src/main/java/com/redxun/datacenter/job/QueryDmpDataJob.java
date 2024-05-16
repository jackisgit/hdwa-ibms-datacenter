package com.redxun.datacenter.job;

import com.esotericsoftware.minlog.Log;
import com.redxun.datacenter.service.DeviceIotdbDataService;
import groovy.util.logging.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * @author abao
 * @since 2024/5/16
 * 调度任务
 */
@Slf4j
@Component
public class QueryDmpDataJob {

    @Autowired
    private DeviceIotdbDataService dataService;


    /**
     * 加载环境品质设备数据
     */
    @Scheduled(cron = "0 0 1 * * ?")
    public void operationEnvironmentObjectData() {
        Log.warn("***开始加载环境品质设备");
        dataService.queryAllObject();
    }

}
