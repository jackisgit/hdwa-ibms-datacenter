package com.redxun.datacenter.service;

import com.baomidou.mybatisplus.extension.service.IService;
import com.redxun.datacenter.entity.DevicePointRelation;

import java.util.List;
import java.util.Map;

public interface DevicePointRelationService extends IService<DevicePointRelation> {

    List<DevicePointRelation> selectList();

}