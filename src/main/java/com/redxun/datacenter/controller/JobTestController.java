
package com.redxun.datacenter.controller;

import com.redxun.common.annotation.ClassDefine;
import com.redxun.common.annotation.MethodDefine;
import com.redxun.common.base.entity.JsonResult;
import com.redxun.common.constant.HttpMethodConstants;
import com.redxun.common.utils.ExceptionUtil;
import com.redxun.core.entity.ProjectDeviceDto;
import com.redxun.datacenter.job.QueryDmpDataJob;
import com.redxun.datacenter.service.CalculateParkService;
import com.redxun.datacenter.service.CalculateParkStrideDayService;
import com.redxun.datacenter.service.DeviceDataServiceInfluxDB;
import com.redxun.datacenter.service.DeviceIotdbDataService;
import com.redxun.datacenter.service.sync.IotDataPushJobSyncKt;
import com.redxun.datacenter.service.sync.IotDataPushJobSyncLy;
import io.swagger.annotations.Api;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import javax.validation.Valid;

@Slf4j
@RestController
@RequestMapping("/datacenter/job")
@Api(tags = "job测试类")
@ClassDefine(title = "job测试类", alias = "JobTestController", path = "/datacenter/job", packages = "datacenter", packageName = "子系统名称")
public class JobTestController {

    @Autowired
    private IotDataPushJobSyncKt iotDataPushJobSyncKt;

    @Autowired
    private IotDataPushJobSyncLy iotDataPushJobSyncLy;

    @Autowired
    private QueryDmpDataJob queryDmpDataJob;

    @Autowired
    private DeviceIotdbDataService deviceIotdbDataService;

    @Autowired
    private DeviceDataServiceInfluxDB deviceDataServiceInfluxDB;

    @Value("${iotdb.isUse}")
    private Boolean isUseIotDB;

    @Value("${influxdb.isUse}")
    private Boolean isUseInfluxDB;

    @Autowired
    private CalculateParkService calculateParkService;

    @Autowired
    private CalculateParkStrideDayService calculateParkStrideDayService;


    @MethodDefine(title = "查询设备点位的实时数据", path = "/test", method = HttpMethodConstants.GET)
    @GetMapping(value = "/test")
    public JsonResult test(@Valid @RequestBody ProjectDeviceDto projectDeviceDto) {
        JsonResult jsonResult = JsonResult.getSuccessResult("返回数据成功!");
        try {
            iotDataPushJobSyncLy.execute();
        } catch (Exception ex) {
            jsonResult.setSuccess(false);
            log.error(ExceptionUtil.getExceptionMessage(ex));
            jsonResult.setMessage(ExceptionUtil.getExceptionMessage(ex));
        }
        return jsonResult;
    }

    @MethodDefine(title = "加载环境品质设备", path = "/loadEnvironment", method = HttpMethodConstants.GET)
    @GetMapping(value = "/loadEnvironment")
    public JsonResult loadEnvironment() {
        JsonResult jsonResult = JsonResult.getSuccessResult("操作成功!");
        try {
            if (isUseIotDB) {
                deviceIotdbDataService.queryAllObject();
            }
            if (isUseInfluxDB) {
                deviceDataServiceInfluxDB.queryAllObject();
            }
        } catch (Exception ex) {
            jsonResult.setSuccess(false);
            log.error(ExceptionUtil.getExceptionMessage(ex));
            jsonResult.setMessage(ExceptionUtil.getExceptionMessage(ex));
        }
        return jsonResult;
    }


    @MethodDefine(title = "计算停车数据", path = "/calculatePark", method = HttpMethodConstants.GET)
    @GetMapping(value = "/calculatePark")
    public JsonResult calculatePark() {
        JsonResult jsonResult = JsonResult.getSuccessResult("操作成功!");
        try {
            calculateParkService.calculateParkData();
        } catch (Exception ex) {
            jsonResult.setSuccess(false);
            log.error(ExceptionUtil.getExceptionMessage(ex));
            jsonResult.setMessage(ExceptionUtil.getExceptionMessage(ex));
        }
        return jsonResult;
    }

    @MethodDefine(title = "计算停车数据-跨天", path = "/calculateParkDataStrideDay", method = HttpMethodConstants.GET)
    @GetMapping(value = "/calculateParkDataStrideDay")
    public JsonResult calculateParkDataStrideDay() {
        JsonResult jsonResult = JsonResult.getSuccessResult("操作成功!");
        try {
            calculateParkStrideDayService.calculateParkDataStrideDay();
        } catch (Exception ex) {
            jsonResult.setSuccess(false);
            log.error(ExceptionUtil.getExceptionMessage(ex));
            jsonResult.setMessage(ExceptionUtil.getExceptionMessage(ex));
        }
        return jsonResult;
    }


}

