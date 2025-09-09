package com.redxun.datacenter.job;

import com.redxun.datacenter.service.DeviceDataServiceInfluxDB;
import com.redxun.datacenter.service.DeviceIotdbDataService;
import com.xxl.job.core.handler.IJobHandler;
import com.xxl.job.core.handler.annotation.XxlJob;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * @author abao
 * @since 2024/5/16
 * 调度任务
 */
@Slf4j
@Component
public class QueryDmpDataJob extends IJobHandler {

    @Autowired
    private DeviceIotdbDataService deviceIotdbDataService;

    @Autowired
    private DeviceDataServiceInfluxDB deviceDataServiceInfluxDB;

    @Value("${iotdb.isUse}")
    private Boolean isUseIotDB;

    @Value("${influxdb.isUse}")
    private Boolean isUseInfluxDB;


    /**
     * 加载环境品质设备数据
     */
    @XxlJob("loadEnvironmentJob")
    @Override
    public void execute() throws Exception {
        log.warn("***开始加载环境品质设备");
        if (isUseIotDB) {
            deviceIotdbDataService.queryAllObject();
        }
        if (isUseInfluxDB) {
            deviceDataServiceInfluxDB.queryAllObject();
        }
    }
}
