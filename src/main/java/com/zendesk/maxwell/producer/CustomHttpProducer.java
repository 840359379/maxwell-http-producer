package com.zendesk.maxwell.producer;

import com.zendesk.maxwell.MaxwellContext;
import com.zendesk.maxwell.row.RowMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Properties;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

public class CustomHttpProducer extends AbstractProducer {
    private static final Logger LOGGER = LoggerFactory.getLogger(CustomHttpProducer.class);

    private final String httpUrl;
    private final BlockingQueue<RowMap> queue;
    private final ExecutorService executor;
    private final HttpClient httpClient;
    private volatile boolean running = true;

    // 统计信息
    private final AtomicLong totalEvents = new AtomicLong();
    private final AtomicLong successEvents = new AtomicLong();
    private final AtomicLong errorEvents = new AtomicLong();

    /**
     * Maxwell 通过反射调用的构造函数 - 必须要有这个构造函数
     */
    public CustomHttpProducer(MaxwellContext context, Properties properties) {
        super(context);

        // 从配置中获取 HTTP URL
        this.httpUrl = properties.getProperty("http.url");
        if (this.httpUrl == null || this.httpUrl.trim().isEmpty()) {
            throw new RuntimeException("必须配置 http.url 属性");
        }

        this.queue = new LinkedBlockingQueue<>(1000);
        this.executor = Executors.newFixedThreadPool(2);
        this.httpClient = new HttpClient();

        // 启动处理线程
        startProcessor();
        // 启动统计线程
        startStatistics();

        LOGGER.info("自定义 HTTP 生产者初始化完成，目标URL: {}", httpUrl);

    }

    private void startProcessor() {
        executor.submit(() -> {
            List<RowMap> batch = new ArrayList<>(100);

            while (running) {
                try {
                    // 收集批量数据
                    batch.clear();
                    RowMap first = queue.take(); // 阻塞直到有数据
                    batch.add(first);
                    totalEvents.incrementAndGet();

                    // 非阻塞地获取更多数据
                    queue.drainTo(batch, 99); // 最多100个
                    totalEvents.addAndGet(batch.size() - 1);

                    // 发送到 HTTP 接口
                    if (sendBatch(batch)) {
                        successEvents.addAndGet(batch.size());
                    } else {
                        errorEvents.addAndGet(batch.size());
                    }

                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    LOGGER.info("处理线程被中断");
                    break;
                } catch (Exception e) {
                    LOGGER.error("处理事件失败", e);
                    errorEvents.incrementAndGet();
                }
            }

            LOGGER.info("处理线程停止");
        });
    }

    private void startStatistics() {
        executor.submit(() -> {
            while (running) {
                try {
                    Thread.sleep(60000); // 每分钟报告一次

                    long total = totalEvents.get();
                    long success = successEvents.get();
                    long error = errorEvents.get();
                    long queueSize = queue.size();

                    LOGGER.info("统计 - 总计: {}, 成功: {}, 失败: {}, 队列: {}, 成功率: {}%",
                            total, success, error, queueSize,
                            total > 0 ? (success * 100 / total) : 0);

                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        });
    }

    @Override
    public void push(RowMap rowMap) throws Exception {
        if (!running) {
            throw new IllegalStateException("生产者已关闭");
        }

        // 将事件放入队列
        if (!queue.offer(rowMap)) {
            LOGGER.warn("队列已满，丢弃事件: {}.{} - {}",
                    rowMap.getDatabase(), rowMap.getTable(), rowMap.getRowType());
            errorEvents.incrementAndGet();
        }
    }

    private boolean sendBatch(List<RowMap> batch) {
        if (batch.isEmpty()) {
            return true;
        }

        try {
            // 转换为 JSON 字符串列表
            List<String> jsonBatch = new ArrayList<>();
            for (RowMap row : batch) {
                String json = row.toJSON();
                if (json != null) {
                    jsonBatch.add(json);
                }
            }

            if (jsonBatch.isEmpty()) {
                return true;
            }

            // 发送 HTTP 请求
            boolean success = httpClient.sendBatch(httpUrl, jsonBatch);

            if (success) {
                LOGGER.debug("成功发送 {} 个事件", jsonBatch.size());
            } else {
                LOGGER.error("发送批量事件失败，大小: {}", jsonBatch.size());
            }

            return success;

        } catch (Exception e) {
            LOGGER.error("发送批量事件异常", e);
            return false;
        }
    }

    public void close() throws IOException {
        LOGGER.info("关闭自定义 HTTP 生产者...");
        running = false;
        executor.shutdownNow();
        httpClient.close();

        // 最终统计
        long total = totalEvents.get();
        long success = successEvents.get();
        long error = errorEvents.get();

        LOGGER.info("最终统计 - 总计: {}, 成功: {}, 失败: {}, 成功率: {}%",
                total, success, error, total > 0 ? (success * 100 / total) : 0);
    }
}