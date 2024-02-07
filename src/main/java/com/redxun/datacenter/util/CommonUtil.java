package com.redxun.datacenter.util;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * @author cgd
 * @Description:通用工具类
 * @date 2023/5/5 6:51 PM
 */
public class CommonUtil {

    private static String isFloat = "-?\\d+(\\.\\d+)?";


    /**
     * @param str
     * @return boolean
     * @Description: 判断字符串中是否包含非英文数字外其他字符，包含非法字符返回true
     * @author cgd
     * @date 2023/5/5 6:42 PM
     */
    public static boolean containsChinese(String str) {
        if (str == null) {
            return false;
        }
        String regex = "^[a-zA-Z0-9_]+$";
        Pattern pattern = Pattern.compile(regex);
        Matcher matcher = pattern.matcher(str);
        return !matcher.find();
    }

    public static boolean checkIsFloat(String str) {
        if (str == null || str.isEmpty()) {
            return false;
        }
        return str.matches(isFloat);
    }

}
