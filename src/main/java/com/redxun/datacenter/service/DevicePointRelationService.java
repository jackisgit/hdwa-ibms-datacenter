package com.redxun.datacenter.service;

import com.baomidou.mybatisplus.extension.service.IService;
import com.redxun.datacenter.entity.DevicePointRelation;

import java.util.List;
import java.util.Map;

public interface DevicePointRelationService extends IService<DevicePointRelation> {

    List<DevicePointRelation> selectList();

    /**
     * 点位编码映射
     *
     * @param deviceCode 设备类型编码
     * @return key: 设备编码_点位编码(慧云)
     * value: 点位编码(信科)_是否必传
     */
    Map<String, List<String>> queryPointCodeRelationMap(String deviceCode);

    /**
     * 点位值
     *
     * @param deviceCode 设备类型编码
     * @return key: 点位编码(信科)
     * value: 字典值_是否必传
     */
    Map<String, String> queryPointValueMap(String deviceCode);

    /**
     * 设备类型编码
     *
     * @return
     */
    Map<String, String> deviceTypeCodeMap();

}