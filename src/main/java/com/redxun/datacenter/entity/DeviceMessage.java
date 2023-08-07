package com.redxun.datacenter.entity;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

/**
 * @description: 设备发送消息对象
 * @author: Liurs
 * @create: 2022-10-17 11:05
 **/
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class DeviceMessage {

    private String mqtt_client_id;

    private String packet_type = "report";

    private Long sequence_no;

    private List<DeviceContent> content;
}
