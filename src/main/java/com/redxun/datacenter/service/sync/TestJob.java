package com.redxun.datacenter.service.sync;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * @author abao
 * @since 2024/11/28
 */
@RestController
@RequestMapping("/datacenter/testJob")
public class TestJob {

    @Autowired
    private IotDataPushJobSyncXt iotDataPushJobSyncXt;

    @RequestMapping("/iotDataPushJobSyncXt")
    public void iotDataPushJobSyncXt() throws Exception {
        iotDataPushJobSyncXt.execute();
    }
}
