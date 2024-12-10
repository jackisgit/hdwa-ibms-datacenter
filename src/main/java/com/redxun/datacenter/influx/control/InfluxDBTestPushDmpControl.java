
package com.redxun.datacenter.influx.control;

import com.redxun.common.annotation.ClassDefine;
import com.redxun.common.base.entity.JsonResult;
import com.redxun.datacenter.influx.sync.*;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@Slf4j
@RestController
@RequestMapping("/datacenter/influxDBTestPushDmp")
@ClassDefine(title = "", alias = "influxDBTestPushDmp", path = "/influxDBTestPushDmp", packages = "datacenter", packageName = "")
public class InfluxDBTestPushDmpControl {

    @Autowired
    private InfluxDBPushJobSyncKt influxDBPushJobSyncKt;

    @Autowired
    private InfluxDBPushJobSyncLy influxDBPushJobSyncLy;

    @Autowired
    private InfluxDBPushJobSyncOther influxDBPushJobSyncOther;

    @Autowired
    private InfluxDBPushJobSyncXt influxDBPushJobSyncXt;

    @Autowired
    private InfluxDBPushJobSyncZm inMemoryPushJobSyncZm;

    /**
     * 测试推送kt
     *
     * @return
     */
    @GetMapping(value = "/pushKt")
    public JsonResult pushKt() {
        JsonResult jsonResult = JsonResult.getSuccessResult("操作成功!");
        influxDBPushJobSyncKt.syncKt();
        return jsonResult;
    }

    /**
     * 测试推送ly
     *
     * @return
     */
    @GetMapping(value = "/pushLy")
    public JsonResult pushLy() {
        JsonResult jsonResult = JsonResult.getSuccessResult("操作成功!");
        influxDBPushJobSyncLy.syncLy();
        return jsonResult;
    }


    /**
     * 测试推送Other数据
     *
     * @return
     */
    @GetMapping(value = "/pushOther")
    public JsonResult pushOther() {
        JsonResult jsonResult = JsonResult.getSuccessResult("操作成功!");
        influxDBPushJobSyncOther.syncOther();
        return jsonResult;
    }


    /**
     * 测试推送Xt数据
     *
     * @return
     */
    @GetMapping(value = "/pushXt")
    public JsonResult pushXt() {
        JsonResult jsonResult = JsonResult.getSuccessResult("操作成功!");
        influxDBPushJobSyncXt.syncXt();
        return jsonResult;
    }


    /**
     * 测试推送Zm数据
     *
     * @return
     */
    @GetMapping(value = "/pushZm")
    public JsonResult pushZm() {
        JsonResult jsonResult = JsonResult.getSuccessResult("操作成功!");
        inMemoryPushJobSyncZm.syncZm();
        return jsonResult;
    }


}

