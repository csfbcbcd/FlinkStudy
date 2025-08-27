package com.csf.functions;

import com.csf.bean.WaterSensor;
import org.apache.flink.api.common.functions.MapFunction;

public class watersensorMapFuncation implements MapFunction<String, WaterSensor> {
    @Override
    public WaterSensor map(String s) throws Exception {
        String[] datas = s.split(",");
        return new WaterSensor(datas[0], Long.valueOf(datas[1]), Integer.valueOf(datas[2]));
    }
}
