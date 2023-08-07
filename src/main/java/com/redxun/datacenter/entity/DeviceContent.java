package com.redxun.datacenter.entity;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * @description: 设备发送消息对象
 * @author: Liurs
 * @create: 2022-10-17 11:05
 **/
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class DeviceContent {

    /**
     * 点位
     */
    private Integer funcid;

    /**
     * 设备ID
     */
    private String meter;

    /**
     * 时间
     */
    private String time;

    /**
     * 采集数据值
     */
    private String value;

    /**
     * 点位code
     */
    private String paramName;
}
