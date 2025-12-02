package com.zendesk.maxwell.producer;

import org.apache.http.HttpResponse;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.conn.ssl.NoopHostnameVerifier;
import org.apache.http.conn.ssl.SSLConnectionSocketFactory;
import org.apache.http.conn.ssl.TrustSelfSignedStrategy;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.ssl.SSLContextBuilder;
import org.apache.http.util.EntityUtils;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLContext;
import java.security.KeyManagementException;
import java.security.KeyStoreException;
import java.security.NoSuchAlgorithmException;
import java.util.List;

public class HttpClient {
    private static final Logger LOGGER = LoggerFactory.getLogger(HttpClient.class);

    private final CloseableHttpClient client;
    private final ObjectMapper objectMapper;
    private final int maxRetries = 3;
    private final long retryDelayMs = 1000;
    private final boolean enableSSL;

    public HttpClient() {
        this(true); // 默认启用 SSL 支持
    }

    public HttpClient(boolean enableSSL) {
        this.enableSSL = enableSSL;

        try {
            if (enableSSL) {
                // 创建信任所有证书的 SSL 上下文
                SSLContext sslContext = SSLContextBuilder.create()
                        .loadTrustMaterial(new TrustSelfSignedStrategy())
                        .build();

                // 创建 SSL socket factory，不验证主机名
                SSLConnectionSocketFactory socketFactory = new SSLConnectionSocketFactory(
                        sslContext,
                        NoopHostnameVerifier.INSTANCE);

                RequestConfig requestConfig = RequestConfig.custom()
                        .setConnectTimeout(5000)
                        .setSocketTimeout(30000)
                        .build();

                this.client = HttpClients.custom()
                        .setDefaultRequestConfig(requestConfig)
                        .setSSLSocketFactory(socketFactory)
                        .build();
            } else {
                // 不使用 SSL
                RequestConfig requestConfig = RequestConfig.custom()
                        .setConnectTimeout(5000)
                        .setSocketTimeout(30000)
                        .build();

                this.client = HttpClients.custom()
                        .setDefaultRequestConfig(requestConfig)
                        .build();
            }

            this.objectMapper = new ObjectMapper();
            LOGGER.debug("HTTP客户端初始化完成，SSL支持: {}", enableSSL);

        } catch (NoSuchAlgorithmException | KeyManagementException | KeyStoreException e) {
            LOGGER.error("初始化HTTP客户端失败", e);
            throw new RuntimeException("HTTP客户端初始化失败", e);
        }
    }

    public boolean sendBatch(String url, List<String> events) {
        if (events == null || events.isEmpty()) {
            LOGGER.debug("事件列表为空，跳过发送");
            return true;
        }

        for (int attempt = 1; attempt <= maxRetries; attempt++) {
            HttpPost post = null;
            try {
                LOGGER.debug("准备发送 {} 个事件到 {} (尝试 {}/{})",
                        events.size(), url, attempt, maxRetries);

                post = new HttpPost(url);
                post.setHeader("Content-Type", "application/json");
                post.setHeader("User-Agent", "Maxwell-Custom-HTTP-Producer/1.0");

                // 方法1：手动构建 JSON 数组，避免双重序列化
                StringBuilder jsonBuilder = new StringBuilder();
                jsonBuilder.append("[");
                for (int i = 0; i < events.size(); i++) {
                    if (i > 0) {
                        jsonBuilder.append(",");
                    }
                    // 直接使用已经序列化的 JSON 字符串，不再重复序列化
                    jsonBuilder.append(events.get(i));
                }
                jsonBuilder.append("]");

                String jsonBody = jsonBuilder.toString();

                LOGGER.debug("发送的JSON数据: {}", jsonBody);

                post.setEntity(new StringEntity(jsonBody, "UTF-8"));

                HttpResponse response = client.execute(post);
                int statusCode = response.getStatusLine().getStatusCode();
                String responseBody = EntityUtils.toString(response.getEntity());

                LOGGER.debug("服务器响应: 状态码={}, 响应体={}", statusCode,
                        responseBody.length() > 500 ? responseBody.substring(0, 500) + "..." : responseBody);

                if (statusCode >= 200 && statusCode < 300) {
                    LOGGER.debug("HTTP请求成功，状态码: {}", statusCode);
                    return true;
                } else {
                    LOGGER.warn("HTTP请求失败: {} - {} (第{}次重试)",
                            statusCode, responseBody.length() > 200 ? responseBody.substring(0, 200) + "..." : responseBody,
                            attempt);

                    if (shouldRetry(statusCode) && attempt < maxRetries) {
                        long delay = retryDelayMs * attempt;
                        LOGGER.debug("等待 {}ms 后重试", delay);
                        Thread.sleep(delay);
                        continue;
                    } else {
                        LOGGER.error("HTTP请求最终失败，状态码: {}", statusCode);
                        return false;
                    }
                }

            } catch (Exception e) {
                LOGGER.warn("HTTP请求异常 (第{}次重试): {}", attempt, e.getMessage());

                if (attempt < maxRetries) {
                    try {
                        long delay = retryDelayMs * attempt;
                        LOGGER.debug("等待 {}ms 后重试", delay);
                        Thread.sleep(delay);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        LOGGER.warn("重试等待被中断");
                        break;
                    }
                } else {
                    LOGGER.error("HTTP请求最终失败", e);
                }
            } finally {
                if (post != null) {
                    post.releaseConnection();
                }
            }
        }

        return false;
    }

    private boolean shouldRetry(int statusCode) {
        // 5xx 服务器错误、429(太多请求)、SSL相关错误可以重试
        return statusCode >= 500 || statusCode == 429;
    }

    public void close() {
        try {
            client.close();
            LOGGER.debug("HTTP客户端已关闭");
        } catch (Exception e) {
            LOGGER.warn("关闭HTTP客户端时发生异常", e);
        }
    }
}