package com.redxun.datacenter.service.sync;

import cn.hutool.core.collection.CollectionUtil;
import cn.hutool.json.JSONUtil;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.parser.Feature;
import com.fasterxml.jackson.databind.ObjectMapper;
//import com.persagy.config.KafkaProducer;
//import com.persagy.dmp.common.PageResult;
//import com.persagy.dmp.dto.ObjectInfoDTO;
//import com.persagy.dmp.service.ObjectService;
//import com.persagy.dmp.service.WdprojRelPersagyprojService;
//import com.persagy.entity.BigDataDevice;
//import com.persagy.service.DevicePointRelationService;
import com.redxun.core.entity.DmpInParam;
import com.redxun.core.entity.DmpResult;
import com.redxun.core.feign.ConfigFeignClient;
import com.redxun.core.feign.DmpFeignClient;
import com.redxun.datacenter.config.KafkaProducer;
import com.redxun.datacenter.dto.ObjectInfoDTO;
import com.redxun.datacenter.entity.BigDataDevice;
//import com.redxun.datacenter.service.DevicePointRelationService;
import com.redxun.datacenter.service.DevicePointRelationService;
import com.redxun.datacenter.util.ConvertUtil;
import com.redxun.datacenter.util.IotDBUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.util.CollectionUtils;

import javax.annotation.Resource;
import java.util.*;
import java.util.concurrent.ThreadPoolExecutor;

@Slf4j
@Service
public class IotDataPushService {

    @Autowired
    KafkaProducer kafkaProducer;

    @Autowired
    private DevicePointRelationService devicePointRelationService;

    @Autowired
    ConfigFeignClient configFeignClient;

    @Autowired
    DmpFeignClient dmpFeignClient;

    @Autowired
    RedisTemplate redisTemplate;

    @Autowired
    private IotDBUtil iotDBUtil;

//    @Autowired
//    private ObjectService objectService;
//
//    @Autowired
//    private WdprojRelPersagyprojService wdprojRelPersagyprojService;

    @Resource
    private ThreadPoolExecutor dmpThreadPoolExecutor;

    private String groupCode = "WD";

//    /***
//     * @description 冷源数据同步
//     * @throws Exception
//     */
//    public void syncLy() {
//        Map<String, String> deviceTypeCodeMap = devicePointRelationService.deviceTypeCodeMap();
//        //获取项目id
//        Map<String, String> projectMap = wdprojRelPersagyprojService.getProjectMap();
//        projectMap.forEach((projectId, wdProjectid) -> {
//            dmpThreadPoolExecutor.execute(() -> {
//                long l = System.currentTimeMillis();
//                log.info("------------------开始广场[{}]Ly数据上传--------------------", projectId);
//                try {
//                    // 查询广场下所有设备点位数据
//                    Map<String, Map<String, String>> objectDataMap = iotDBUtil.queryObjectDataMap(projectId);
//                    if("Pj1504020100".equals(projectId) || "Pj3202810019".equals(projectId)){
//                        for (String eqid :objectDataMap.keySet()){
//                            log.info("广场：{},查询出设备数据：{}",projectId,eqid);
//                        }
//                    }
//                    //冷站系统
//                    sendXt(projectId, wdProjectid, "ACCC", "冷站系统", "CCS", objectDataMap);
//                    //热源系统
//                    sendXt(projectId, wdProjectid, "ACCH", "热源系统", "HSGC", objectDataMap);
//
//                    //获取冷源下所有设备
//                    List<ObjectInfoDTO> deviceList = this.queryEquipBySystem(groupCode, projectId, "ACCC");
//                    for (ObjectInfoDTO infoDTO : deviceList) {
//                        if("Pj1504020100".equals(projectId) || "Pj3202810019".equals(projectId)){
//                            log.info("广场：{},查询出获取冷源下所有设备：{}",projectId,infoDTO.getId());
//                        }
//                        BigDataDevice bigDataDevice = perfectBaseData(infoDTO, projectId, wdProjectid, deviceTypeCodeMap, null);
//                        if("Pj1504020100".equals(projectId) || "Pj3202810019".equals(projectId)){
//                            log.info("广场：{},设备ID:{},封装好的数据：{}",projectId,bigDataDevice.getDeviceUID(),bigDataDevice.toString());
//                        }
//                        if (bigDataDevice == null) {
//                            continue;
//                        }
//                        JSONObject jsonData = iotDBUtil.queryData(projectId, infoDTO, null, objectDataMap);
//                        if (jsonData != null && jsonData.size() > 0) {
//                            bigDataDevice.setData(jsonData);
//                            String json = new ObjectMapper().writeValueAsString(bigDataDevice);
//                            kafkaProducer.send(JSONObject.parseObject(json, Feature.OrderedField));
//                            if("Pj1504020100".equals(projectId) || "Pj3202810019".equals(projectId)){
//                                log.info("广场：{},发送消息成功：{}", projectId, json);
//                            }
//                            //log.info("推送syncLy数据:{}", JSONObject.parseObject(json, Feature.OrderedField));
//                        }
//                    }
//                    log.info("+++++++++++++++++++广场[{}]Ly数据上传耗时：{}秒+++++++++++++++++++", projectId, (System.currentTimeMillis() - l) / 1000.0);
//                } catch (Exception e) {
//                    e.printStackTrace();
//                }
//            });
//        });
//    }

    /***
     * @description 给水、排水、DDC、环境品质、空调末端
     * @throws Exception
     */
    public void syncKt() {
        Map<String, String> deviceTypeCodeMap = devicePointRelationService.deviceTypeCodeMap();
        //获取项目id
        //TODO
        //Map<String, String> projectMap = wdprojRelPersagyprojService.getProjectMap();
        //{"Pj3306040050":"1001138","Pj3303030010":"1000385","Pj3306210010":"1000295","Pj3503020030":"1000393","Pj3413020010":"1001141","Pj4202020700":"1000887","Pj4307020030":"1001124","Pj1101050001":"1001067","Pj3412020020":"1001006","Pj4401830001":"1000643","Pj3505030030":"1000391","Pj2101060150":"1000266","Pj4503050040":"1000924","Pj1301080090":"1000269","Pj4103050100":"1000300","Pj3201130020":"1001809","Pj3405040030":"1000708","Pj5101060270":"1000383","Pj3415024000":"1001154","Pj3501040080":"1000268","Pj3701030060":"1000263","Pj3202820010":"1000523","Pj4414020040":"1001127","Pj2102110210":"1000423","Pj3202810019":"1000386","Pj3202060020":"1000524","Pj3305021010":"1001149","Pj3101151320":"1000274","Pj3310020020":"1001106","Pj3502110010":"1000546","Pj4419001220":"1001010","Pj3304020130":"1000884","Pj3501810070":"1000768","Pj3601130010":"1000384","Pj1504020100":"1000644","Pj3611020000":"1001137","Pj3706020010":"1000773","Pj1501050050":"1000303","Pj3208120110":"1000270","Pj3212020030":"1000273","Pj3506811020":"1001128","Pj4501091000":"1001404","Pj5001130030":"1001009","Pj3101141180":"1000108"}
        Map<String, String> projectMap = configFeignClient.getProjectRelationMap();
        projectMap.forEach((projectId, wdProjectid) -> {
            dmpThreadPoolExecutor.execute(() -> {
                long l = System.currentTimeMillis();
                log.info("------------------开始广场[{}]Kt数据上传--------------------", projectId);
                try {
                    // 查询广场下所有设备点位数据
                    Map<String, Map<String, String>> objectDataMap = iotDBUtil.queryObjectDataMap(projectId);

                    JSONObject objJs = this.querySubSystem(groupCode, projectId, "WSDW");
                    //{"classCode":"WSDW","manualAutoSet":"manualAutoSet_WSDW_ef17ec2e-903","updateTime":1690163376000,"localId":"WSDW","virtualInfoCodes":[],"grouping":1,"ibmsxianshimingcheng":"给水","valid":1,"localName":"给水","createTime":1690163376000,"name":"系统-FW2R2","ibmsxianshibianma":"WSDW","id":"Sy33060400508e948743fb4647df9d13aa0fef17ec2e","objType":"system","projectId":"Pj3306040050"}
                    JSONObject objPs = this.querySubSystem(groupCode, projectId, "WSST");
                    JSONObject objDdc = this.querySubSystem(groupCode, projectId, "WEBA");
                    JSONObject objHjpz = this.querySubSystem(groupCode, projectId, "WEIE");
                    JSONObject objKtmd = this.querySubSystem(groupCode, projectId, "ACAT");
                    //获取给水、排水、DDC、环境品质下所有设备
                    //TODO
                    //List<ObjectInfoDTO> deviceListJs = objectService.queryEquipBySystemId(groupCode, projectId, objJs.getString("id"), null);
                    DmpInParam dmpInParam = new DmpInParam();
                    dmpInParam.setGroupCode(groupCode);
                    dmpInParam.setProjectId(projectId);
                    JSONObject condition = new JSONObject();
                    JSONObject criteria = new JSONObject();
                    criteria.put("所属系统-id", objJs.getString("id"));
                    condition.put("criteria", criteria);
                    condition.put("objType", "equipment");
                    DmpResult<JSONArray> deviceListJs = dmpFeignClient.listObjectDataFeign(dmpInParam);


//                    List<ObjectInfoDTO> deviceListJs = new ArrayList<>();
//                    String deviceListJsStr = "{\"classCode\":\"WSDWWT\",\"ibmsxianshibianma\":\"B2-DWT-1\",\"ibmsxianshimingcheng\":\"生活水箱1#\",\"id\":\"Eq3415024000a5e04de337884c62a39cdf206bececf1\",\"localId\":\"1\",\"name\":\"生活水箱1#\",\"wd_huiyunbendibianma\":\"B2-DWT-1\",\"wd_huiyunbendimingcheng\":\"生活水箱1#\"}";
//                    ObjectInfoDTO s = JSONObject.parseObject(deviceListJsStr, ObjectInfoDTO.class);
//                    deviceListJs.add(s);
//                   List<ObjectInfoDTO> deviceListPs = objectService.queryEquipBySystemId(groupCode, projectId, objPs.getString("id"), null);
//                    List<ObjectInfoDTO> deviceListDdc = objectService.queryEquipBySystemId(groupCode, projectId, objDdc.getString("id"), null);
//                    List<ObjectInfoDTO> deviceListHjpz = objectService.queryEquipBySystemId(groupCode, projectId, objHjpz.getString("id"), null);
//                    List<ObjectInfoDTO> deviceListKtmd = objectService.queryEquipBySystemId(groupCode, projectId, objKtmd.getString("id"), null);
//                    deviceListJs.addAll(deviceListPs);
//                    deviceListJs.addAll(deviceListDdc);
//                    deviceListJs.addAll(deviceListHjpz);
//                    deviceListJs.addAll(deviceListKtmd);

                    //TODO 等待DMP数据调通后处理
//                    for (ObjectInfoDTO infoDTO : deviceListJs) {
//                        BigDataDevice bigDataDevice = perfectBaseData(infoDTO, projectId, wdProjectid, deviceTypeCodeMap, null);
//                        if (bigDataDevice == null) {
//                            continue;
//                        }
//                        JSONObject jsonData = iotDBUtil.queryData(projectId, infoDTO, null, objectDataMap);
//                        if (jsonData != null && jsonData.size() > 0) {
//                            bigDataDevice.setData(jsonData);
//                            String json = new ObjectMapper().writeValueAsString(bigDataDevice);
//                            JSONObject jsonObject = JSONObject.parseObject(json, Feature.OrderedField);
//                            kafkaProducer.send(jsonObject);
//                            //log.info("推送syncKt数据:{}", JSONObject.parseObject(json, Feature.OrderedField));
//                        }
//                    }
                    log.info("+++++++++++++++++++广场[{}]Kt数据上传耗时：{}秒+++++++++++++++++++", projectId, (System.currentTimeMillis() - l) / 1000.0);
                } catch (Exception e) {
                    e.printStackTrace();
                }
            });
        });
    }

    //    /***
//     * @description 公共照明、夜景照明
//     * @throws Exception
//     */
//    public void syncZm() {
//        Map<String, String> deviceTypeCodeMap = devicePointRelationService.deviceTypeCodeMap();
//        //获取项目id
//        Map<String, String> projectMap = wdprojRelPersagyprojService.getProjectMap();
//        projectMap.forEach((projectId, wdProjectid) -> {
//            dmpThreadPoolExecutor.execute(() -> {
//                long l = System.currentTimeMillis();
//                log.info("------------------开始广场[{}]Zm数据上传--------------------", projectId);
//                try {
//                    // 查询广场下所有设备点位数据
//                    Map<String, Map<String, String>> objectDataMap = iotDBUtil.queryObjectDataMap(projectId);
//
//                    JSONObject objZm = this.querySubSystem(groupCode, projectId, "SELT");
//                    //获取公共照明、夜景照明下所有设备
//                    List<ObjectInfoDTO> deviceListZm = objectService.queryEquipBySystemId(groupCode, projectId, objZm.getString("id"), null);
//                    for (ObjectInfoDTO infoDTO : deviceListZm) {
//                        BigDataDevice bigDataDevice = perfectBaseData(infoDTO, projectId, wdProjectid, deviceTypeCodeMap, null);
//                        if (bigDataDevice == null) {
//                            continue;
//                        }
//                        JSONObject jsonData = iotDBUtil.queryData(projectId, infoDTO, null, objectDataMap);
//                        if (jsonData != null && jsonData.size() > 0) {
//                            bigDataDevice.setData(jsonData);
//                            String json = new ObjectMapper().writeValueAsString(bigDataDevice);
//                            kafkaProducer.send(JSONObject.parseObject(json, Feature.OrderedField));
//                            //log.info("推送syncZm数据:{}", JSONObject.parseObject(json, Feature.OrderedField));
//                        }
//                    }
//                    log.info("+++++++++++++++++++广场[{}]Zm数据上传耗时：{}秒+++++++++++++++++++", projectId, (System.currentTimeMillis() - l) / 1000.0);
//                } catch (Exception e) {
//                    e.printStackTrace();
//                }
//            });
//        });
//    }
//
//    /***
//     * 慧云公共照明系统（HYPL）
//     * 慧云夜景照明系统（HYNL）
//     * 慧云暖通空调系统（HYHVAC）
//     * 慧云给排水系统（HYWSD）
//     * 慧云电梯运行系统（HYELEV）
//     * 慧云视频监控系统（HYVS）
//     * 慧云停车管理系统（HYGM）
//     * 慧云防盗报警系统（HYSA）
//     * 慧云门禁管理系统（HYAC）
//     * 慧云变配电监测系统（HYETD）
//     * 慧云客流统计系统（HYPFS）
//     * 慧云能源管理系统（HYEM）
//     * @description 系统及设备
//     * @throws Exception
//     */
//    public void syncXt() {
//        //获取项目id
//        Map<String, String> projectMap = wdprojRelPersagyprojService.getProjectMap();
//        projectMap.forEach((projectId, wdProjectid) -> {
//            dmpThreadPoolExecutor.execute(() -> {
//                long l = System.currentTimeMillis();
//                log.info("------------------开始广场[{}]Xt数据上传--------------------", projectId);
//                // 查询广场下所有设备点位数据
//                Map<String, Map<String, String>> objectDataMap = iotDBUtil.queryObjectDataMap(projectId);
//
//                //给水系统
//                sendXt(projectId, wdProjectid, "WSDW", "慧云给排水系统", "HYWSD", objectDataMap);
//                //客流
//                sendXt(projectId, wdProjectid, "WEPM", "慧云客流统计系统", "HYPFS", objectDataMap);
//
//                //公共照明
//                sendXt(projectId, wdProjectid, "SELT", "慧云公共照明系统", "HYPL", objectDataMap);
//                //夜景照明
//                sendXt(projectId, wdProjectid, "SEYJ", "慧云夜景照明系统", "HYNL", objectDataMap);
//                //暖通空调
//                sendXt(projectId, wdProjectid, "ACAT", "慧云暖通空调系统", "HYHVAC", objectDataMap);
//                //电梯
//                sendXt(projectId, wdProjectid, "SEEL", "慧云电梯运行系统", "HYELEV", objectDataMap);
//                //视频监控
//                sendXt(projectId, wdProjectid, "SPVS", "慧云视频监控系统", "HYVS", objectDataMap);
//                //停车
//                sendXt(projectId, wdProjectid, "WEGM", "慧云停车管理系统", "HYGM", objectDataMap);
//                //防盗报警
//                sendXt(projectId, wdProjectid, "SPIA", "慧云防盗报警系统", "HYSA", objectDataMap);
//                //门禁
//                sendXt(projectId, wdProjectid, "SPEG", "慧云门禁管理系统", "HYAC", objectDataMap);
//                //变配电
//                sendXt(projectId, wdProjectid, "SETD", "慧云变配电监测系统", "HYETD", objectDataMap);
//                //能源
//                sendXt(projectId, wdProjectid, "WEEM", "慧云能源管理系统", "HYEM", objectDataMap);
//                log.info("+++++++++++++++++++广场[{}]Xt数据上传耗时：{}秒+++++++++++++++++++", projectId, (System.currentTimeMillis() - l) / 1000.0);
//            });
//        });
//    }
//
//    /**
//     * @param projectId
//     * @param deviceCode    deviceCode
//     * @param msg
//     * @param deviceType    信科子系统编码
//     * @param objectDataMap 设备点位数据
//     */
//    private void sendXt(String projectId, String wdProjectId, String deviceCode, String msg, String deviceType, Map<String, Map<String, String>> objectDataMap) {
//        try {
//            List<ObjectInfoDTO> objectInfoDTOList = querySubSystemList(groupCode, projectId, deviceCode);
//            for (ObjectInfoDTO infoDTO : objectInfoDTOList) {
//                BigDataDevice bigDataDevice = perfectBaseData(infoDTO, projectId, wdProjectId, null, deviceType);
//                if (bigDataDevice == null) {
//                    return;
//                }
//                JSONObject jsonData = iotDBUtil.queryData(projectId, infoDTO, deviceCode, objectDataMap);
////                log.info(JSONUtil.toJsonStr(jsonData));
//                if (jsonData != null && jsonData.size() > 0) {
//                    bigDataDevice.setData(jsonData);
//                    String json = new ObjectMapper().writeValueAsString(bigDataDevice);
//                    kafkaProducer.send(JSONObject.parseObject(json, Feature.OrderedField));
//                    // log.info("推送{}数据: {}", msg, JSONObject.parseObject(json, Feature.OrderedField));
//                }
//            }
//        } catch (Exception e) {
//            log.error("推送" + msg + "数据失败", e);
//        }
//    }
//
//    /***
//     * @description 其他系统及设备（给水系统、排水系统、 电梯系统、视频监控系统、停车管理系统、防盗报警系统、门禁管理系统、配电监测系统、能源管理系统）
//     * @throws Exception
//     */
//    public void syncOther() {
//        Map<String, String> deviceTypeCodeMap = devicePointRelationService.deviceTypeCodeMap();
//        //获取项目id
//        Map<String, String> projectMap = wdprojRelPersagyprojService.getProjectMap();
//        projectMap.forEach((projectId, wdProjectid) -> {
//            dmpThreadPoolExecutor.execute(() -> {
//                long l = System.currentTimeMillis();
//                log.info("------------------开始广场[{}]Other数据上传--------------------", projectId);
//                try {
//                    // 查询广场下所有设备点位数据
//                    Map<String, Map<String, String>> objectDataMap = iotDBUtil.queryObjectDataMap(projectId);
//
//                    JSONObject objJsxt = this.querySubSystem(groupCode, projectId, "WSDW");
//                    JSONObject objPsxt = this.querySubSystem(groupCode, projectId, "WSST");
//                    JSONObject objDtxt = this.querySubSystem(groupCode, projectId, "SEEL");
//                    JSONObject objSpjk = this.querySubSystem(groupCode, projectId, "SPVS");
//                    JSONObject objTcgl = this.querySubSystem(groupCode, projectId, "CFPK");
//                    JSONObject objFdbj = this.querySubSystem(groupCode, projectId, "SPIA");
//                    JSONObject objMjgl = this.querySubSystem(groupCode, projectId, "SPEG");
//                    JSONObject objPdjk = this.querySubSystem(groupCode, projectId, "SETD");
//                    //获取冷源下所有设备
//                    List<ObjectInfoDTO> deviceList = new ArrayList<>();
//                    if (objJsxt != null) {
//                        List<ObjectInfoDTO> deviceListJsxt = objectService.queryEquipBySystemId(groupCode, projectId, objJsxt.getString("id"), null);
//                        deviceList.addAll(deviceListJsxt);
//                    }
//                    if (objPsxt != null) {
//                        List<ObjectInfoDTO> deviceListPsxt = objectService.queryEquipBySystemId(groupCode, projectId, objPsxt.getString("id"), null);
//                        deviceList.addAll(deviceListPsxt);
//                    }
//                    if (objDtxt != null) {
//                        List<ObjectInfoDTO> deviceListDtxt = objectService.queryEquipBySystemId(groupCode, projectId, objDtxt.getString("id"), null);
//                        deviceList.addAll(deviceListDtxt);
//                    }
//                    if (objSpjk != null) {
//                        List<ObjectInfoDTO> deviceListSpjk = objectService.queryEquipBySystemId(groupCode, projectId, objSpjk.getString("id"), null);
//                        deviceList.addAll(deviceListSpjk);
//                    }
//                    if (objTcgl != null) {
//                        List<ObjectInfoDTO> deviceListTcgl = objectService.queryEquipBySystemId(groupCode, projectId, objTcgl.getString("id"), null);
//                        deviceList.addAll(deviceListTcgl);
//                    }
//                    if (objFdbj != null) {
//                        List<ObjectInfoDTO> deviceListFdbj = objectService.queryEquipBySystemId(groupCode, projectId, objFdbj.getString("id"), null);
//                        deviceList.addAll(deviceListFdbj);
//                    }
//                    if (objMjgl != null) {
//                        List<ObjectInfoDTO> deviceListMjgl = objectService.queryEquipBySystemId(groupCode, projectId, objMjgl.getString("id"), null);
//                        deviceList.addAll(deviceListMjgl);
//                    }
//                    if (objPdjk != null) {
//                        List<ObjectInfoDTO> deviceListPdjk = objectService.queryEquipBySystemId(groupCode, projectId, objPdjk.getString("id"), null);
//                        deviceList.addAll(deviceListPdjk);
//                    }
//                    for (ObjectInfoDTO infoDTO : deviceList) {
//                        BigDataDevice bigDataDevice = perfectBaseData(infoDTO, projectId, wdProjectid, deviceTypeCodeMap, null);
//                        if (bigDataDevice == null) {
//                            continue;
//                        }
//                        JSONObject jsonData = iotDBUtil.queryData(projectId, infoDTO, null, objectDataMap);
//                        if (jsonData != null && jsonData.size() > 0) {
//                            bigDataDevice.setData(jsonData);
//                            String json = new ObjectMapper().writeValueAsString(bigDataDevice);
//                            kafkaProducer.send(JSONObject.parseObject(json, Feature.OrderedField));
//                            // log.info("推送syncOther数据:{}", JSONObject.parseObject(json, Feature.OrderedField));
//                        }
//                    }
//                    log.info("+++++++++++++++++++广场[{}]Other数据上传耗时：{}秒+++++++++++++++++++", projectId, (System.currentTimeMillis() - l) / 1000.0);
//                } catch (Exception e) {
//                    e.printStackTrace();
//                }
//            });
//        });
//    }
//
//
    private JSONObject querySubSystem(String groupCode, String projectId, String classCode) throws Exception {
        DmpInParam param = new DmpInParam();
        param.setGroupCode(groupCode);
        param.setProjectId(projectId);
        param.setClassCode(classCode);
        DmpResult<JSONArray> dmpResult = dmpFeignClient.listObjectDataFeign(param);
        if (dmpResult != null && !CollectionUtils.isEmpty(dmpResult.getData())) {
            log.info("查询DMP获取设备系统信息,项目id：{},返回结果：{}", projectId, dmpResult);
            return dmpResult.getData().getJSONObject(0);
        }
//        PageResult<JSONArray> pageResult = objectService.queryObjectList(groupCode, projectId, classCode);
//        if (pageResult != null && !CollectionUtils.isEmpty(pageResult.getData())) {
//            JSONArray objArr = pageResult.getData(JSONArray.class);
//            return objArr.getJSONObject(0);
//        }
        return null;
//        String result = "{\"classCode\":\"WSDW\",\"manualAutoSet\":\"manualAutoSet_WSDW_ef17ec2e-903\",\"updateTime\":1690163376000,\"localId\":\"WSDW\",\"virtualInfoCodes\":[],\"grouping\":1,\"ibmsxianshimingcheng\":\"给水\",\"valid\":1,\"localName\":\"给水\",\"createTime\":1690163376000,\"name\":\"系统-FW2R2\",\"ibmsxianshibianma\":\"WSDW\",\"id\":\"Sy33060400508e948743fb4647df9d13aa0fef17ec2e\",\"objType\":\"system\",\"projectId\":\"Pj3306040050\"}";
//        return JSONObject.parseObject(result);
    }


    //    private List<ObjectInfoDTO> querySubSystemList(String groupCode, String projectId, String classCode) throws Exception {
//        List<ObjectInfoDTO> result = new ArrayList<>();
//        PageResult<JSONArray> pageResult = objectService.queryObjectList(groupCode, projectId, classCode);
//        if (pageResult != null && !CollectionUtils.isEmpty(pageResult.getData())) {
//            JSONArray objArr = pageResult.getData(JSONArray.class);
//            for (int i = 0; i < objArr.size(); i++) {
//                JSONObject obj = objArr.getJSONObject(i);
//                String jsonStr = JSON.toJSONString(obj);
//                if (StringUtils.isNotBlank(jsonStr)) {
//                    result.add(JSON.parseObject(jsonStr, ObjectInfoDTO.class));
//                }
//            }
//        }
//        return result;
//    }
//
//    private List<ObjectInfoDTO> queryEquipBySystem(String groupCode, String projectId, String classCode) throws Exception {
//        List<ObjectInfoDTO> result = new ArrayList<>();
//        PageResult<JSONArray> pageResult = objectService.queryObjectList(groupCode, projectId, classCode);
//        if (pageResult != null && !CollectionUtils.isEmpty(pageResult.getData())) {
//            JSONArray objArr = pageResult.getData(JSONArray.class);
//            for (int i = 0; i < objArr.size(); i++) {
//                JSONObject obj = objArr.getJSONObject(i);
//                result.addAll(objectService.queryEquipBySystemId(groupCode, projectId, obj.getString("id"), null));
//            }
//        }
//        return result;
//    }
//
    private BigDataDevice perfectBaseData(ObjectInfoDTO info, String projectId, String wdProjectId, Map<String, String> deviceTypeCodeMap, String deviceType) {
        if (StringUtils.isBlank(deviceType)) {
            String[] split = info.getIbmsxianshibianma().split("-");
            if (split.length > 1) {
                deviceType = split[1];
            }
            // 不包含的设备类型进行过滤
            if (CollectionUtil.isNotEmpty(deviceTypeCodeMap) && StringUtils.isBlank(deviceTypeCodeMap.get(deviceType))) {
                log.info("设备类型[{}]不存在, projectId: {}, info: {}", deviceType, projectId, JSONUtil.toJsonStr(info));
                return null;
            }
            deviceType = deviceTypeCodeMap.get(deviceType);
        }
        String uuid = UUID.randomUUID().toString().replaceAll("-", "");
        BigDataDevice bigDataDeviceBuilder = BigDataDevice.builder().msgID(uuid).sendTime(ConvertUtil.getNewDateTime()).buildingCode(wdProjectId).msgType("DEVRUN").version("v1.0").batchNo(getNo(projectId)).operationTime(ConvertUtil.getNewDateTime()).deviceUID(info.getId()).deviceCnName(StringUtils.isBlank(deviceType) ? info.getWdHuiyunbendimingcheng() : info.getIbmsxianshimingcheng()).deviceType(deviceType).build();
        return bigDataDeviceBuilder;
    }

    public String getNo(String projectId) {
        String redisKey = "deviceReal_uniqueNo_" + projectId;
        Long increment = redisTemplate.opsForValue().increment(redisKey);
        if (increment == null) {
            throw new RuntimeException("redis命令执行失败");
        }
        return increment.toString();
    }
//
//    public void testJob(String eqid) {
//        String projectId = "Pj3501810070";
//        String wdProjectId = "1000768";
//        try {
//            // 查询广场下所有设备点位数据
//            Map<String, Map<String, String>> objectDataMap = iotDBUtil.queryObjectDataMap(projectId);
//
//            Map<String, String> deviceTypeCodeMap = devicePointRelationService.deviceTypeCodeMap();
//
//            JSONObject objDdc = this.querySubSystem(groupCode, projectId, "WEBA");
//            JSONObject objHjpz = this.querySubSystem(groupCode, projectId, "WEIE");
//            JSONObject objKtmd = this.querySubSystem(groupCode, projectId, "ACAT");
//            JSONObject objJsxt = this.querySubSystem(groupCode, projectId, "WSDW");
//            JSONObject objPsxt = this.querySubSystem(groupCode, projectId, "WSST");
//            JSONObject objDtxt = this.querySubSystem(groupCode, projectId, "SEEL");
//            JSONObject objSpjk = this.querySubSystem(groupCode, projectId, "SPVS");
//            JSONObject objTcgl = this.querySubSystem(groupCode, projectId, "CFPK");
//            JSONObject objFdbj = this.querySubSystem(groupCode, projectId, "SPIA");
//            JSONObject objMjgl = this.querySubSystem(groupCode, projectId, "SPEG");
//            JSONObject objPdjk = this.querySubSystem(groupCode, projectId, "SETD");
//            JSONObject objZm = this.querySubSystem(groupCode, projectId, "SELT");
//            //获取冷源下所有设备
//            List<ObjectInfoDTO> deviceList = new ArrayList<>();
//            if (objJsxt != null) {
//                List<ObjectInfoDTO> deviceListJsxt = objectService.queryEquipBySystemId(groupCode, projectId, objJsxt.getString("id"), null);
//                deviceList.addAll(deviceListJsxt);
//            }
//            if (objPsxt != null) {
//                List<ObjectInfoDTO> deviceListPsxt = objectService.queryEquipBySystemId(groupCode, projectId, objPsxt.getString("id"), null);
//                deviceList.addAll(deviceListPsxt);
//            }
//            if (objDtxt != null) {
//                List<ObjectInfoDTO> deviceListDtxt = objectService.queryEquipBySystemId(groupCode, projectId, objDtxt.getString("id"), null);
//                deviceList.addAll(deviceListDtxt);
//            }
//            if (objSpjk != null) {
//                List<ObjectInfoDTO> deviceListSpjk = objectService.queryEquipBySystemId(groupCode, projectId, objSpjk.getString("id"), null);
//                deviceList.addAll(deviceListSpjk);
//            }
//            if (objTcgl != null) {
//                List<ObjectInfoDTO> deviceListTcgl = objectService.queryEquipBySystemId(groupCode, projectId, objTcgl.getString("id"), null);
//                deviceList.addAll(deviceListTcgl);
//            }
//            if (objFdbj != null) {
//                List<ObjectInfoDTO> deviceListFdbj = objectService.queryEquipBySystemId(groupCode, projectId, objFdbj.getString("id"), null);
//                deviceList.addAll(deviceListFdbj);
//            }
//            if (objMjgl != null) {
//                List<ObjectInfoDTO> deviceListMjgl = objectService.queryEquipBySystemId(groupCode, projectId, objMjgl.getString("id"), null);
//                deviceList.addAll(deviceListMjgl);
//            }
//            if (objPdjk != null) {
//                List<ObjectInfoDTO> deviceListPdjk = objectService.queryEquipBySystemId(groupCode, projectId, objPdjk.getString("id"), null);
//                deviceList.addAll(deviceListPdjk);
//            }
//            if (objDdc != null) {
//                List<ObjectInfoDTO> deviceListDdc = objectService.queryEquipBySystemId(groupCode, projectId, objDdc.getString("id"), null);
//                deviceList.addAll(deviceListDdc);
//            }
//            if (objHjpz != null) {
//                List<ObjectInfoDTO> deviceListHjpz = objectService.queryEquipBySystemId(groupCode, projectId, objHjpz.getString("id"), null);
//                deviceList.addAll(deviceListHjpz);
//            }
//            if (objKtmd != null) {
//                List<ObjectInfoDTO> deviceListKtmd = objectService.queryEquipBySystemId(groupCode, projectId, objKtmd.getString("id"), null);
//                deviceList.addAll(deviceListKtmd);
//            }
//            if (objZm != null) {
//                List<ObjectInfoDTO> deviceListZm = objectService.queryEquipBySystemId(groupCode, projectId, objZm.getString("id"), null);
//                deviceList.addAll(deviceListZm);
//            }
//            deviceList.addAll(this.queryEquipBySystem(groupCode, projectId, "ACCC"));
//            Set<String> collect = deviceList.stream().map(ObjectInfoDTO::getId).collect(Collectors.toSet());
//            System.err.println(collect.contains(eqid));
//
//            for (ObjectInfoDTO infoDTO : deviceList) {
//                if (Objects.equals(infoDTO.getId(), eqid)) {
//                    System.err.println(eqid);
//                    BigDataDevice bigDataDevice = perfectBaseData(infoDTO, projectId, wdProjectId, deviceTypeCodeMap, null);
//                    if (bigDataDevice == null) {
//                        continue;
//                    }
//                    JSONObject jsonData = iotDBUtil.queryData(projectId, infoDTO, null, objectDataMap);
//                    log.info(JSONUtil.toJsonStr(jsonData));
//                    if (jsonData != null && jsonData.size() > 0) {
//                        bigDataDevice.setData(jsonData);
//                        String json = new ObjectMapper().writeValueAsString(bigDataDevice);
////                        kafkaProducer.send(JSONObject.parseObject(json, Feature.OrderedField));
//                        log.info("推送测试数据:{}", JSONObject.parseObject(json, Feature.OrderedField));
//                    }
//                }
//            }
//        } catch (Exception e) {
//            e.printStackTrace();
//        }
//        log.info("推送测试数据完毕");
//    }

}