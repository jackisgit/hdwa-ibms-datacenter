package com.redxun.datacenter.dto;

import com.alibaba.fastjson.annotation.JSONField;
import lombok.Data;

import java.io.Serializable;

/**
 * @author cgd
 * @Description:对象基本信息
 * @date 2023/9/19 2:35 PM
 */
@Data
public class ObjectInfoDTO implements Serializable {
    private static final long serialVersionUID = 1L;

    //对象id
    private String id;

    //名称
    private String name;

    //本地编码
    private String localId;

    //本地名称
    private String localName;

    //对象类型
    private String classCode;

    //WD本地编码
    @JSONField(name = "wd_huiyunbendibianma")
    private String wdHuiyunbendibianma;

    //WD本地名称
    @JSONField(name = "wd_huiyunbendimingcheng")
    private String wdHuiyunbendimingcheng;

}
