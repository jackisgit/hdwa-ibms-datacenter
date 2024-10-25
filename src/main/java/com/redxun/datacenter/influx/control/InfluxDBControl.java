
package com.redxun.datacenter.influx.control;

import com.redxun.common.annotation.ClassDefine;
import com.redxun.common.annotation.MethodDefine;
import com.redxun.common.base.entity.JsonResult;
import com.redxun.common.constant.HttpMethodConstants;
import com.redxun.common.utils.ExceptionUtil;
import com.redxun.core.entity.ProjectDeviceDto;
import com.redxun.datacenter.influx.service.InfluxDBService;
import com.redxun.datacenter.job.QueryDmpDataJob;
import com.redxun.datacenter.service.sync.IotDataPushJobSyncKt;
import com.redxun.datacenter.service.sync.IotDataPushJobSyncLy;
import io.swagger.annotations.Api;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import javax.validation.Valid;

@Slf4j
@RestController
@RequestMapping("/influxDBControl")
@ClassDefine(title = "", alias = "influxDBControl", path = "/influxDBControl", packages = "datacenter", packageName = "")
public class InfluxDBControl {

    @Autowired
    private InfluxDBService influxDBService;


    @MethodDefine(title = "测试", path = "/test", method = HttpMethodConstants.GET)
    @GetMapping(value = "/test")
    public JsonResult test() {
        JsonResult jsonResult = JsonResult.getSuccessResult("操作成功!");
        jsonResult.setData(influxDBService.queryData());
        return jsonResult;
    }



}

