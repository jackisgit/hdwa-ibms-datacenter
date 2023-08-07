package com.redxun.datacenter.entity;

import com.alibaba.fastjson.JSONObject;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * @description: 对接大数据中心设备实时数据
 * @author: Liurs
 * @create: 2023-02-09 11:05
 **/
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class BigDataDevice {

    /**
     * 消息编号
     */
    private String msgID;

    /**
     * 发送时间戳 2018-07-20 11:12:35
     */
    private String sendTime;

    /**
     * 广场代码
     */
    private String buildingCode;

    /**
     * 消息类型
     */
    private String msgType;

    /**
     * 文档版本
     */
    private String version;

    /**
     * 数据批次号
     */
    private String batchNo;

    /**
     * 数据切片时间
     */
    private String operationTime;

    /**
     * 设备ID
     */
    private String deviceUID;

    /**
     * 设备名称
     */
    private String deviceCnName;

    /**
     * 设备类型
     */
    private String deviceType;

    /**
     * 点位
     */
    private JSONObject data;

    @Override
    public String toString() {
        return "BigDataDevice{" +
                "msgID='" + msgID + '\'' +
                ", sendTime='" + sendTime + '\'' +
                ", buildingCode='" + buildingCode + '\'' +
                ", msgType='" + msgType + '\'' +
                ", version='" + version + '\'' +
                ", batchNo='" + batchNo + '\'' +
                ", operationTime='" + operationTime + '\'' +
                ", deviceUID='" + deviceUID + '\'' +
                ", deviceCnName='" + deviceCnName + '\'' +
                ", deviceType='" + deviceType + '\'' +
                ", data=" + data +
                '}';
    }
}
