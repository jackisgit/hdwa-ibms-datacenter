
package com.redxun.datacenter.influx.control;

import com.redxun.common.annotation.ClassDefine;
import com.redxun.common.annotation.MethodDefine;
import com.redxun.common.base.entity.JsonResult;
import com.redxun.common.constant.HttpMethodConstants;
import com.redxun.datacenter.influx.entity.InfluxDBInsertParam;
import com.redxun.datacenter.influx.entity.InfluxDBQueryPageParam;
import com.redxun.datacenter.influx.entity.InfluxDBQueryParam;
import com.redxun.datacenter.influx.service.InfluxDBService;
import com.redxun.datacenter.influx.service.InfluxDBTemplate;
import com.redxun.datacenter.util.ConvertUtil;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

@Slf4j
@RestController
@RequestMapping("/datacenter/influxDB")
@ClassDefine(title = "", alias = "influxDBControl", path = "/influxDBControl", packages = "datacenter", packageName = "")
public class InfluxDBControl {

    @Autowired
    private InfluxDBService influxDBService;

    @Autowired
    private InfluxDBTemplate influxDBTemplate;

    /**
     * 查询最后一条数据
     *
     * @param param
     * @return
     */
    @MethodDefine(title = "查询最后一条数据", path = "/queryLastData", method = HttpMethodConstants.POST)
    @PostMapping(value = "/queryLastData")
    public JsonResult queryLastData(@RequestBody InfluxDBQueryParam param) {
        JsonResult jsonResult = JsonResult.getSuccessResult("操作成功!");
        jsonResult.setData(influxDBService.queryLastData(param));
        return jsonResult;
    }

    /**
     * 查询最后一条数据
     *
     * @param param
     * @return
     */
    @MethodDefine(title = "查询广场所有设备最后一条数据", path = "/queryMultipleTablesLastData", method = HttpMethodConstants.POST)
    @PostMapping(value = "/queryMultipleTablesLastData")
    public JsonResult queryMultipleTablesLastData(@RequestBody InfluxDBQueryParam param) {
        JsonResult jsonResult = JsonResult.getSuccessResult("操作成功!");
        jsonResult.setData(influxDBService.queryMultipleTablesLastData(param));
        return jsonResult;
    }

    /**
     * 查询数据
     *
     * @param param
     * @return
     */
    @MethodDefine(title = "查询数据", path = "/queryData", method = HttpMethodConstants.POST)
    @PostMapping(value = "/queryData")
    public JsonResult queryData(@RequestBody @Validated InfluxDBQueryParam param) {
        JsonResult jsonResult = JsonResult.getSuccessResult("操作成功!");
        jsonResult.setData(influxDBService.queryData(param));
        return jsonResult;
    }

    /**
     * 分页查询数据
     *
     * @param param
     * @return
     */
    @MethodDefine(title = "分页查询数据", path = "/queryDataPage", method = HttpMethodConstants.POST)
    @PostMapping(value = "/queryDataPage")
    public JsonResult queryDataPage(@RequestBody @Validated InfluxDBQueryPageParam param) {
        JsonResult jsonResult = JsonResult.getSuccessResult("操作成功!");
        jsonResult.setData(influxDBService.queryDataPage(param));
        return jsonResult;
    }


    /**
     * 查询平均数
     *
     * @param param
     * @return
     */
    @MethodDefine(title = "查询平均数", path = "/queryDataAvgGroupByTime", method = HttpMethodConstants.POST)
    @PostMapping(value = "/queryDataAvgGroupByTime")
    public JsonResult queryDataAvgGroupByTime(@RequestBody @Validated InfluxDBQueryParam param) {
        JsonResult jsonResult = JsonResult.getSuccessResult("操作成功!");
        jsonResult.setData(influxDBService.queryDataAvgGroupByTime(param));
        return jsonResult;
    }


    /**
     * 插入单条数据
     *
     * @param param
     * @return
     */
    @MethodDefine(title = "插入数据", path = "/insert", method = HttpMethodConstants.POST)
    @PostMapping(value = "/insert")
    public JsonResult insert(@RequestBody InfluxDBInsertParam param) {
        JsonResult jsonResult = JsonResult.getSuccessResult("操作成功!");

        String measurement = param.getProjectId() + "_" + param.getObjectId();
        //时间
        String time = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMddHHmmss"));
        //处理时间，5分钟为片段，一个小时12个片段，取当前所在片段时间
        long timeMillis = ConvertUtil.roundFive(time);
        influxDBTemplate.insert(measurement, timeMillis, param.getTags(), param.getFields());

        return jsonResult;
    }


}

