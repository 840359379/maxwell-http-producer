package com.zendesk.maxwell.producer;

import com.zendesk.maxwell.MaxwellContext;


import java.util.Properties;

public class CustomHttpProducerFactory implements ProducerFactory {

    public CustomHttpProducerFactory() {
        System.out.println("=== CustomHttpProducerFactory 构造函数被调用 ===");
    }

    @Override
    public AbstractProducer createProducer(MaxwellContext context) {
        System.out.println("=== CustomHttpProducerFactory.createProducer 被调用 ===");

        // 从 MaxwellConfig 获取自定义属性
        Properties customProperties = context.getConfig().customProducerProperties;
        System.out.println("Custom Properties: " + customProperties);

        return new CustomHttpProducer(context, customProperties);
    }
}