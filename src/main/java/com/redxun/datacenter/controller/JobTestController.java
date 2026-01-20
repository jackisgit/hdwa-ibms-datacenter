
package com.redxun.datacenter.controller;

import com.alibaba.fastjson.JSONObject;
import com.redxun.common.annotation.ClassDefine;
import com.redxun.common.annotation.MethodDefine;
import com.redxun.common.base.entity.JsonResult;
import com.redxun.common.constant.HttpMethodConstants;
import com.redxun.common.utils.ExceptionUtil;
import com.redxun.core.entity.ProjectDeviceDto;
import com.redxun.datacenter.entity.DeviceMessage;
import com.redxun.datacenter.job.QueryDmpDataJob;
import com.redxun.datacenter.service.*;
import com.redxun.datacenter.service.sync.IotDataPushJobSyncKt;
import com.redxun.datacenter.service.sync.IotDataPushJobSyncLy;
import io.swagger.annotations.Api;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.*;

import javax.validation.Valid;
import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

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

    @Autowired
    private CalculateParkDataHistoryService calculateParkDataHistoryService;

    @Autowired
    private DeviceDataServiceRedis deviceDataServiceRedis;

    @Value("${data.projectId}")
    private String projectIds;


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

    @MethodDefine(title = "计算停车数据-历史", path = "/calculateParkDataHistory", method = HttpMethodConstants.GET)
    @PostMapping(value = "/calculateParkDataHistory")
    public JsonResult calculateParkDataHistory(@RequestBody Map<String, String> params) {
        JsonResult jsonResult = JsonResult.getSuccessResult("操作成功!");
        try {
            //指定计算广场和时间
            String projectIdsInPut = params.get("projectIdsInPut");
            String startTimeInPut = params.get("startTimeInPut");
            String endTimeInPut = params.get("endTimeInPut");

            if (StringUtils.isEmpty(projectIdsInPut)) {
                projectIdsInPut = projectIds;
            }

            if (StringUtils.isNotBlank(startTimeInPut)) {
                LocalDate startDate = LocalDate.parse(startTimeInPut);
                LocalDate endDate = LocalDate.parse(endTimeInPut);
                for (LocalDate date = startDate; !date.isAfter(endDate); date = date.plusDays(1)) {
                    log.warn("计算当前日期：" + date);
                    //计算当天
                    calculateParkDataHistoryService.calculateParkData(projectIdsInPut, date);
                    //计算跨天数据
                    calculateParkDataHistoryService.calculateParkDataStrideDay(projectIdsInPut, date.plusDays(1));
                }
            } else {
                // 计算昨天的数据
                calculateParkDataHistoryService.calculateParkData(projectIdsInPut, LocalDate.now().minusDays(1));
                //计算昨天跨到今天的数据
                calculateParkDataHistoryService.calculateParkDataStrideDay(projectIdsInPut, LocalDate.now());
            }
        } catch (Exception ex) {
            jsonResult.setSuccess(false);
            log.error(ExceptionUtil.getExceptionMessage(ex));
            jsonResult.setMessage(ExceptionUtil.getExceptionMessage(ex));
        }
        return jsonResult;
    }


    @PostMapping("/loadFromFile")
    public JsonResult loadDeviceMessageFromFile(@RequestParam("filePath") String filePath) {
        List<DeviceMessage> result = new ArrayList<>();
        File file = new File(filePath);
        if (!file.exists() || !file.isFile()) {
            throw new IllegalArgumentException("文件不存在：" + filePath);
        }

        // 提取 mgs【...】 中 JSON 的正则
        Pattern pattern = Pattern.compile("mgs【(\\{.*?\\})】");

        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(new FileInputStream(file), StandardCharsets.UTF_8))) {

            String line;
            while ((line = reader.readLine()) != null) {
                try {
                    Matcher matcher = pattern.matcher(line);
                    if (!matcher.find()) {
                        continue;
                    }

                    String json = matcher.group(1);
                    DeviceMessage message = JSONObject.parseObject(json, DeviceMessage.class);

                    if (message != null && message.getContent() != null) {
                        result.add(message);
                    }
                } catch (Exception e) {
                    // 单行解析失败不影响整体
                    log.warn("解析日志行失败，已忽略：{}", line, e);
                }
            }
        } catch (Exception e) {
            log.error("读取文件失败", e);
            throw new RuntimeException("读取文件失败", e);
        }

        log.info("从文件中解析得到 DeviceMessage 数量：{}", result.size());

        deviceDataServiceRedis.saveLatestDeviceDataToRedis(result);

        return JsonResult.Success();
    }


}

