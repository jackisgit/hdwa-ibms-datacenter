package com.redxun.datacenter.util;


import cn.hutool.core.collection.CollectionUtil;
import com.redxun.datacenter.config.IotdbConfig;
import com.redxun.datacenter.service.DevicePointRelationService;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.isession.pool.SessionDataSetWrapper;
import org.apache.iotdb.session.pool.SessionPool;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

@Slf4j
@Service
public class IotDBUtil {

    @Autowired
    IotdbConfig iotdbConfig;

    @Autowired
    DevicePointRelationService devicePointRelationService;

    public Map<String, Map<String, String>> queryObjectDataMap(String projectId) {
        long l = System.currentTimeMillis();
        Map<String, Map<String, String>> objectDataMap = new HashMap<>();
        SessionDataSetWrapper sessionDataSetWrapper = null;
        SessionPool sessionPool = iotdbConfig.getSessionPool();
        String sql = "select last* from root.wanda." + projectId + ".*";
        try {
            sessionDataSetWrapper = sessionPool.executeQueryStatement(sql);
            SessionDataSet.DataIterator iterator = sessionDataSetWrapper.iterator();
            while (iterator.next()) {
                String code = iterator.getString("Timeseries");
                if (code.split("\\.").length == 5) {
                    // 设备id
                    String objectId = code.split("\\.")[3];
                    // 点位编码
                    String property = code.split("\\.")[4];
                    // 点位值
                    String value = iterator.getString("Value");
                    Map<String, String> dataMap = objectDataMap.get(objectId);
                    if (CollectionUtil.isEmpty(dataMap)) {
                        dataMap = new HashMap<>();
                    }
                    dataMap.put(property, value);
                    objectDataMap.put(objectId, dataMap);
                }
            }
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            if (sessionDataSetWrapper != null) {
                sessionDataSetWrapper.close();
            }
        }
        log.info("查询广场[{}]设备点位数据总耗时: {}秒, 共{}条", projectId, (System.currentTimeMillis() - l) / 1000.0, objectDataMap.size());
        return objectDataMap;
    }
//
//    public JSONObject queryData(String projectId, ObjectInfoDTO info, String deviceCode, Map<String, Map<String, String>> objectDataMap) {
//        JSONObject jsonData = new JSONObject();
//        try {
//            if (StringUtils.isBlank(deviceCode)) {
//                String[] split = info.getIbmsxianshibianma().split("-");
//                if (split.length < 2) {
//                    return null;
//                }
//                deviceCode = split[split.length-2];
//            }
//            // 查询点位编码映射
//            Map<String, List<String>> pointCodeRelationMap = devicePointRelationService.queryPointCodeRelationMap(deviceCode);
//            if (CollectionUtil.isEmpty(pointCodeRelationMap)) {
//                return null;
//            }
//            Map<String, String> pointValueMap = devicePointRelationService.queryPointValueMap(deviceCode);
//            // 获取设备下点位数据
//            Map<String, String> dataMap = objectDataMap.get(info.getId());
//            if (CollectionUtil.isNotEmpty(dataMap)) {
//                for (Map.Entry<String, String> entry : dataMap.entrySet()) {
//                    // 点位编码
//                    String property = entry.getKey();
//                    // 点位值
//                    String value = entry.getValue();
//                    List<String> pointCodeList = pointCodeRelationMap.get(deviceCode + "_" + property);
//                    if (CollectionUtil.isNotEmpty(pointCodeList)) {
//                        for (String s : pointCodeList) {
//                            String pointCodeXk = s.substring(0, s.lastIndexOf("_"));
//                            String requiredType = s.substring(s.lastIndexOf("_") + 1);
//                            String pointValue = pointValueMap.get(pointCodeXk);
//                            String dictValue = pointValue.substring(0, pointValue.indexOf("_"));
//                            jsonData.put(pointCodeXk, getPointValue(property, value, dictValue, requiredType, projectId, pointCodeXk));
//                        }
//                    }
////                    log.info("==property: {}, value: {}", property, value);
//                }
//            }
//
//            pointValueMap.forEach((key, value) -> {
//                if (jsonData.get(key) == null) {
//                    // 特殊点位处理
//                    if (Objects.equals(key, "SWP_LocalAutoStatus")) {
//                        jsonData.put(key, "1.自动");
//                    } else if (key.endsWith("IsolationSet")) {
//                        jsonData.put(key, "0.正常");
//                    } else if (key.endsWith("OnlineStatus")) {
//                        jsonData.put(key, "1.在线");
//                    } else {
//                        String requiredType = value.substring(value.lastIndexOf("_") + 1);
//                        if (Objects.equals(requiredType, "M")) {
//                            jsonData.put(key, "NULL");
//                        } else {
//                            jsonData.put(key, "");
//                        }
//                    }
//                }
//            });
//        } catch (Exception e) {
//            e.printStackTrace();
//        }
//        if(info.getId().equals("Eq1504020100c4865e3ccba841b7b70a7691e19f2efd")){
//            log.info("设备ID:Eq1504020100c4865e3ccba841b7b70a7691e19f2efd},封装好的json：{}",jsonData);
//        }
//        return jsonData;
//    }

    /**
     * 获取点位值
     *
     * @param property     慧云点位编码
     * @param value        慧云点位值
     * @param dictValue    字典值
     * @param requiredType 是否必传
     * @return
     */
    private String getPointValue(String property, String value, String dictValue, String requiredType, String projectId, String pointCodeXk) {
        if (StringUtils.isBlank(value)) {
            return Objects.equals(requiredType, "M") ? "NULL" : "";
        } else {
            if (StringUtils.isNotBlank(dictValue) && !dictValue.equalsIgnoreCase("null")) {
                value = value.substring(0, value.length() - 2);
                // 特殊点位处理
                switch (property) {
                    case "seasonChangeSet":
                        return Objects.equals(value, "0") ? "3.冬季" : (Objects.equals(value, "1") ? "1.夏季" : "2.换热季");
                    case "openStatus":
                        return Objects.equals(value, "2") ? "0.关闭" : "1.开启";
                    default:
                        if (Objects.equals(projectId, "Pj4401830001") &&
                                (Objects.equals(pointCodeXk, "FAU_BAIBMSCtrlStatus")
                                        || Objects.equals(pointCodeXk, "SAF_BAIBMSCtrlStatus")
                                        || Objects.equals(pointCodeXk, "DEAF_BAIBMSCtrlStatus")
                                        || Objects.equals(pointCodeXk, "EWAC_BAIBMSCtrlStatus"))) {
                            if (Objects.equals(value, "1") || Objects.equals(value, "2")) {
                                return "0.BA控制";
                            } else if (Objects.equals(value, "3")) {
                                return "1.慧云控制";
                            }
                        } else if (Objects.equals(projectId, "Pj3505030030") && Objects.equals(pointCodeXk, "CCS_BAIBMSCtrlStatus")) {
                            if (Objects.equals(value, "1")) {
                                return "0.BA控制";
                            } else if (Objects.equals(value, "2") || Objects.equals(value, "3")) {
                                return "1.慧云控制";
                            }
                        }
                        String[] valueArr = dictValue.split(" ");
                        for (String v : valueArr) {
                            if (Objects.equals(v.substring(0, 1), value)) {
                                return v;
                            }
                        }
                }
                return "";
            }
        }
        return value;
    }

}