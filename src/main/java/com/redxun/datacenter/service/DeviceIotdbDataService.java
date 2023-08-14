package com.redxun.datacenter.service;


import cn.hutool.core.collection.CollectionUtil;
import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
//import com.persagy.dmp.common.PageResult;
//import com.persagy.dmp.service.DictService;
//import com.persagy.dmp.service.ObjectService;
import com.redxun.datacenter.config.IotdbConfig;
import com.redxun.datacenter.constant.DataConstant;
import com.redxun.datacenter.dto.ProjectDeviceDto;
import com.redxun.datacenter.dto.ProjectPointDto;
import com.redxun.datacenter.entity.DeviceContent;
import com.redxun.datacenter.entity.DeviceMessage;
import com.redxun.datacenter.util.CommonUtil;
import com.redxun.datacenter.util.ConvertUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.isession.pool.SessionDataSetWrapper;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/***
 * @title: TimeSeriesDBService
 * @company: 惠达万安
 * @author: Liurs
 * @Date: 2022年10月13日 16:22
 **/
@Service
@Slf4j
public class DeviceIotdbDataService {

    //定义LOG的输出
    private final static Logger logger = LoggerFactory.getLogger(DeviceIotdbDataService.class);

    @Autowired
    IotdbConfig iotdbConfig;

//    @Autowired
//    private ObjectService objectService;

    private static final String projectCode = "WD";

    private Map<String, JSONObject> jsonObjectMap = new HashMap<>();

    @Value("${data.projectId}")
    private String projectId;

    /**
     * @param data
     * @throws Exception
     * @Description 插入iot数据库
     */
    public void saveDeviceDataToIotdb(DeviceMessage data) throws Exception {
        if (data != null) {
            String mqtt_client_id = data.getMqtt_client_id();
            List<DeviceContent> contentList = data.getContent();
            String[] mqttSplit = mqtt_client_id.split("-");
            if (mqttSplit.length > 3) {
                String gcId = mqttSplit[2];
                if (projectId.contains(gcId)) {
                    List<String> measurements = new ArrayList<>();
                    List<String> measurementsValue = new ArrayList<>();
                    if (contentList != null && contentList.size() > 0) {
                        for (DeviceContent content : contentList) {
                            String meter = content.getMeter();
                            String time = content.getTime();
                            String paramName = content.getParamName();
                            if (CommonUtil.containsChinese(paramName)) {
                                logger.info("iotdb数据入库包含中文 参数名：{}", paramName);
                                continue;
                            }
                            long timeMillis = ConvertUtil.roundFive(time);
                            String value = content.getValue();
                            JSONObject objJson = jsonObjectMap.get(meter);
                            String otsTableName = "";
                            if (objJson != null) {
                                otsTableName = queryObject(objJson, gcId, meter);
                            }
                            if (StringUtils.isNotEmpty(value) && StringUtils.isNotEmpty(paramName)) {
                                measurements.add(paramName);
                                measurementsValue.add(value);
                                //根节点+存储组+广场ID+设备+功能仪表号
                                String tableName = DataConstant.IOTDB_ROOT
                                        + "." + DataConstant.IOTDB_GROUP
                                        + ".Pj" + gcId + "."
                                        + meter;
                                try {
                                    iotdbConfig.getSessionPool().insertRecord(tableName, timeMillis, measurements, measurementsValue);
//                                    logger.info("iotdb数据入库：tableName:[{}], measurements:[{}], values:[{}]", tableName, measurements, measurementsValue);
                                    if (StringUtils.isNotEmpty(otsTableName)) {
                                        iotdbConfig.getSessionPool().insertRecord(otsTableName, timeMillis, measurements, measurementsValue);
//                                        logger.info("iotdb数据入库：tableName:[{}], measurements:[{}], values:[{}]", otsTableName, measurements, measurementsValue);
                                    }
                                } catch (Exception e) {
//                                    e.printStackTrace();
//                                    logger.info("iotdb数据入库异常：tableName:[{}], measurements:[{}], values:[{}]", tableName, measurements, measurementsValue);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    /**
     * @param list
     * @Description:批量插入iotdb
     * @author cgd
     * @date 2023/5/8 8:20 AM
     */
    public void batchSaveDeviceDataToIotdb(List<DeviceMessage> list) throws Exception {
        List<String> deviceIds = new ArrayList<>(2000);
        List<Long> times = new ArrayList<>(2000);
        List<List<String>> measurementsList = new ArrayList<>(2000);
        List<List<String>> valuesList = new ArrayList<>(2000);

        List<String> otsDeviceIds = new ArrayList<>(2000);
        List<Long> otsTimes = new ArrayList<>(2000);
        List<List<String>> otsMeasurementsList = new ArrayList<>(2000);
        List<List<String>> otsValuesList = new ArrayList<>(2000);
        for (DeviceMessage data : list) {
            if (data != null) {
                String mqtt_client_id = data.getMqtt_client_id();
                List<DeviceContent> contentList = data.getContent();
                String[] mqttSplit = mqtt_client_id.split("-");
                if (mqttSplit.length > 3) {
                    String gcId = mqttSplit[2];
                    if (projectId.contains(gcId)) {
                        List<String> measurements = new ArrayList<>();
                        List<String> measurementsValue = new ArrayList<>();
                        if (contentList != null && contentList.size() > 0) {
                            for (DeviceContent content : contentList) {
                                String meter = content.getMeter();
                                if (CommonUtil.containsChinese(meter)) {
//                                    logger.info("iotdb数据入库包含中文 参数名：{}", paramName);
                                    continue;
                                }
                                String time = content.getTime();
                                String paramName = content.getParamName();
                                if (CommonUtil.containsChinese(paramName)) {
//                                    logger.info("iotdb数据入库包含中文 参数名：{}", paramName);
                                    continue;
                                }
                                long timeMillis = ConvertUtil.roundFive(time);
                                String value = content.getValue();
                                //如果值长度大于25位，不合理数据，不保存
                                if (value != null && value.length() > 40) {
                                    logger.info("iotdb数据入库包含非法数据 项目id:Pj{}, eqid:{},参数名:{}，值为:{}", gcId, meter, paramName, value);
                                    continue;
                                }
                                JSONObject objJson = jsonObjectMap.get(meter);
                                String otsTableName = "";
                                if (objJson != null) {
                                    otsTableName = queryObject(objJson, gcId, meter);
                                }
                                if (StringUtils.isNotEmpty(value) && StringUtils.isNotEmpty(paramName)) {
                                    measurements.add(paramName);
                                    measurementsValue.add(value);
                                    //根节点+存储组+广场ID+设备+功能仪表号
                                    String tableName = DataConstant.IOTDB_ROOT
                                            + "." + DataConstant.IOTDB_GROUP
                                            + ".Pj" + gcId + "."
                                            + meter;
                                    deviceIds.add(tableName);
                                    times.add(timeMillis);
                                    measurementsList.add(measurements);
                                    valuesList.add(measurementsValue);
                                    if (StringUtils.isNotEmpty(otsTableName)) {
                                        otsDeviceIds.add(otsTableName);
                                        otsTimes.add(timeMillis);
                                        otsMeasurementsList.add(measurements);
                                        otsValuesList.add(measurementsValue);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        if (deviceIds.size() > 0) {
            try {
                iotdbConfig.getSessionPool().insertRecords(deviceIds, times, measurementsList, valuesList);
                logger.info("批量插入iotdb成功的数据量是：{}", deviceIds.size());
            } catch (Exception e) {
//                logger.error("批量插入iotdb失败：{}", e.getMessage());
                logger.error("批量插入iotdb失败：{}，插入的deviceIds:{},measurementsList:{},valuesList:{}",
                        e.getMessage(), deviceIds, measurementsList, valuesList);
            }
        }
        if (otsDeviceIds.size() > 0) {
            try {
                iotdbConfig.getSessionPool().insertRecords(otsDeviceIds, otsTimes, otsMeasurementsList, otsValuesList);
                logger.info("批量插入ots-iotdb成功的数据量是：{}", otsDeviceIds.size());
            } catch (Exception e) {
                logger.error("批量插入ots-iotd失败：{}", e.getMessage());
            }
        }
    }


    public String queryObject(JSONObject objJson, String gcId, String objectId) throws Exception {
        String otsTableName = "";
        //环境品质需算楼层平均温度 单独处理
        if (objJson != null && objJson.size() > 0) {
            String classCode = objJson.getString("classCode");
            String floorId = objJson.getString("所在楼层-id");
            if (StringUtils.isNotEmpty(classCode) && classCode.startsWith("OTS") && StringUtils.isNotEmpty(floorId)) {
                otsTableName = DataConstant.IOTDB_ROOT
                        + "." + DataConstant.IOTDB_GROUP
                        + ".Pj" + gcId
                        + "." + classCode
                        + "." + floorId
                        + "." + objectId;
            }
        }
        return otsTableName;
    }

    /**
     * @param projectDeviceDto
     * @return java.util.List<com.redxun.datacenter.dto.ProjectPointDto>
     * @Description:根据设备点位批量查询实时值
     * @author cgd
     * @date 2023/8/14 7:25 PM
     */
    public List<ProjectPointDto> findDevicePointList(ProjectDeviceDto projectDeviceDto) {
        List<String> pathList = new ArrayList<>();
        String pointPre = "root.wanda." + projectDeviceDto.getProjectId() + ".";
        for (ProjectPointDto pointDto : projectDeviceDto.getData()) {
            String path = pointPre + pointDto.getObjectId() + "." + pointDto.getInfoCode();
            pathList.add(path);
            pointDto.setPath(path);
        }

        try {
            SessionDataSetWrapper sessionDataSetWrapper = iotdbConfig.getSessionPool().executeLastDataQuery(pathList);
            List<String> columnNames = sessionDataSetWrapper.getColumnNames();
            SessionDataSet.DataIterator iterator = sessionDataSetWrapper.iterator();
            while (iterator.next()) {
                for (ProjectPointDto pointDto : projectDeviceDto.getData()) {
                    if (pointDto.getPath().equals(iterator.getString("Timeseries"))) {
                        pointDto.setData(Float.parseFloat(iterator.getString("Value")));
                        break;
                    }
                }
            }
        } catch (StatementExecutionException e) {
            throw new RuntimeException(e);
        } catch (IoTDBConnectionException e) {
            throw new RuntimeException(e);
        }
        return projectDeviceDto.getData();
    }

    /***
     *
     * @param
     * @return
     * @Description 环境品质 楼层温度曲线
     * @throws Exception
     */
//    @PostConstruct
//    public Map<String, JSONObject> queryAllObject() throws Exception {
//        String[] split = projectId.split("#");
//        for (String id : split) {
//            try {
//                PageResult<JSONArray> otsetp = objectService.queryObjectList(projectCode, id, "OTSETP"); //
//                PageResult<JSONArray> otsetp2 = objectService.queryObjectList(projectCode, id, "OTSERH"); //
//                PageResult<JSONArray> otsetp3 = objectService.queryObjectList(projectCode, id, "OTSECT"); //
//                PageResult<JSONArray> otsetp4 = objectService.queryObjectList(projectCode, id, "OTSEIL"); //
//                otsetp.addAll(otsetp2);
//                otsetp.addAll(otsetp3);
//                otsetp.addAll(otsetp4);
//                JSONArray data = otsetp.getData();
//                if (data.size() > 0) {
//                    for (Object object : data) {
//                        JSONObject jsonObject = (JSONObject) JSON.toJSON(object);
//                        jsonObjectMap.put(jsonObject.getString("id"), jsonObject);
//                    }
//                }
//            } catch (Exception e) {
//                logger.info("{}项目不存在", projectId);
//            }
//
//        }
//        return jsonObjectMap;
//    }


}
