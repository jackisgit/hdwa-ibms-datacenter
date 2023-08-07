package com.redxun.datacenter.entity;

import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import io.swagger.annotations.ApiModelProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
* 设备点位关联表
*/
@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
@TableName(value = "device_point_relation",autoResultMap = true)
public class DevicePointRelation implements Serializable {
    /**
     * 主键id
     */
    @TableId(value = "id")
    @ApiModelProperty(value="主键id")
    private Long logicalGroupingId;

    /**
     * 子系统名称
     */
    @TableField(value = "subsystem_name")
    @ApiModelProperty(value="子系统名称")
    private String subsystemName;

    /**
     * 子系统编码
     */
    @TableField(value = "subsystem_code")
    @ApiModelProperty(value="子系统编码")
    private String subsystemCode;

    /**
     * 设备类型名称
     */
    @TableField(value = "device_type_name")
    @ApiModelProperty(value="设备类型名称")
    private String deviceTypeName;

    /**
     * 设备类型编码
     */
    @TableField(value = "device_type_code")
    @ApiModelProperty(value="设备类型编码")
    private String deviceTypeCode;

    /**
     * 点位名称
     */
    @TableField(value = "point_name")
    @ApiModelProperty(value="点位名称")
    private String pointName;

    /**
     * 点位编码(信科)
     */
    @TableField(value = "point_code_xk")
    @ApiModelProperty(value="点位编码(信科)")
    private String pointCodeXk;

    /**
     * 类型
     */
    @TableField(value = "type")
    @ApiModelProperty(value="类型")
    private String type;

    /**
     * 物理单位
     */
    @TableField(value = "unit")
    @ApiModelProperty(value="物理单位")
    private String unit;

    /**
     * 字典值
     */
    @TableField(value = "dict_value")
    @ApiModelProperty(value="字典值")
    private String dictValue;

    @TableField(value = "required_type")
    private String requiredType;

    /**
     * 点位编码(慧云)
     */
    @TableField(value = "point_code_hy")
    @ApiModelProperty(value="点位编码(慧云)")
    private String pointCodeHy;

    /**
     * 设备编码
     */
    @TableField(value = "device_code_hy")
    @ApiModelProperty(value="设备编码")
    private String deviceCodeHy;

}