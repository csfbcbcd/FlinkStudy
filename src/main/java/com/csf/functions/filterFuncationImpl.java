package com.csf.functions;

import com.csf.bean.WaterSensor;
import org.apache.flink.api.common.functions.FilterFunction;

public class filterFuncationImpl implements FilterFunction<WaterSensor> {


    @Override
    public boolean filter(WaterSensor waterSensor) throws Exception {
        return "sensor_1".equals(waterSensor.id);
    }
}
