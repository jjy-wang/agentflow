package cn.com.agentflow.mcp;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 极简 MCP（Model Context Protocol）客户端，走 streamable HTTP + JSON-RPC 2.0。
 *
 * <p>只实现运行时真正需要的四个方法：{@code initialize}、{@code notifications/initialized}、
 * {@code tools/list}、{@code tools/call}。协议细节全部封装在这里，工具治理留在
 * {@code ToolRegistry} / {@code ToolExecutor}，两者通过 {@code ToolMeta} 解耦。
 *
 * <p>局限（刻意不做，避免为未验证的场景增加复杂度）：
 * 只解析 JSON 响应，不解析 text/event-stream 分帧；stdio 传输未实现。
 */
@Slf4j
public class McpClient {

    /** 与主流 MCP Server 兼容的协议版本 */
    private static final String PROTOCOL_VERSION = "2024-11-05";

    private final String serverName;
    private final WebClient webClient;
    private final ObjectMapper mapper;
    private final long timeoutMs;
    private final AtomicLong ids = new AtomicLong();

    /** 每个 client 只握手一次；tools/list 与 tools/call 都依赖它 */
    private volatile boolean initialized;

    public McpClient(String serverName, String url, String apiKey, long timeoutMs, ObjectMapper mapper) {
        this.serverName = serverName;
        this.mapper = mapper;
        this.timeoutMs = timeoutMs > 0 ? timeoutMs : 5000;
        WebClient.Builder builder = WebClient.builder()
                .baseUrl(url)
                .defaultHeader("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                .defaultHeader("Accept", "application/json, text/event-stream");
        if (apiKey != null && !apiKey.isBlank()) {
            builder.defaultHeader("Authorization", "Bearer " + apiKey);
        }
        this.webClient = builder.build();
    }

    /** 握手：initialize 必须成功，initialized 通知允许失败（部分 server 不校验） */
    public Mono<Void> initialize() {
        if (initialized) {
            return Mono.empty();
        }
        ObjectNode params = mapper.createObjectNode();
        params.put("protocolVersion", PROTOCOL_VERSION);
        ObjectNode clientInfo = params.putObject("clientInfo");
        clientInfo.put("name", "agentflow");
        clientInfo.put("version", "1.0.0");
        params.putObject("capabilities");
        return rpc("initialize", params)
                .then(sendNotification("notifications/initialized"))
                .doOnSuccess(ignored -> initialized = true)
                .doOnError(e -> log.warn("MCP 握手失败: server={} err={}", serverName, e.toString()));
    }

    /** tools/list：返回远端工具原始 JSON 数组，字段解析交给注册器 */
    public Mono<List<JsonNode>> listTools() {
        return initialize()
                .then(rpc("tools/list", mapper.createObjectNode()))
                .map(result -> {
                    List<JsonNode> tools = new ArrayList<>();
                    JsonNode arr = result.path("tools");
                    if (arr.isArray()) {
                        arr.forEach(tools::add);
                    }
                    return tools;
                });
    }

    /** tools/call：arguments 直接透传，由远端 schema 校验；本地 ToolExecutor 已先校验过一次 */
    public Mono<JsonNode> callTool(String name, JsonNode arguments) {
        ObjectNode params = mapper.createObjectNode();
        params.put("name", name);
        params.set("arguments", arguments == null ? mapper.createObjectNode() : arguments);
        return initialize().then(rpc("tools/call", params));
    }

    private Mono<JsonNode> rpc(String method, ObjectNode params) {
        ObjectNode body = mapper.createObjectNode();
        body.put("jsonrpc", "2.0");
        body.put("id", ids.incrementAndGet());
        body.put("method", method);
        body.set("params", params);
        return webClient.post()
                .bodyValue(body)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .timeout(Duration.ofMillis(timeoutMs))
                .onErrorMap(e -> e instanceof McpException ? e
                        : new McpException("MCP " + serverName + " " + method + " 调用失败: " + e, e))
                .flatMap(root -> {
                    JsonNode error = root.path("error");
                    if (!error.isMissingNode() && !error.isNull()) {
                        return Mono.error(new McpException(
                                "MCP " + serverName + " " + method + " 返回错误: " + error));
                    }
                    return Mono.just(root.path("result"));
                });
    }

    /** JSON-RPC 通知：没有 id，也没有 result，失败不影响主流程 */
    private Mono<Void> sendNotification(String method) {
        ObjectNode body = mapper.createObjectNode();
        body.put("jsonrpc", "2.0");
        body.put("method", method);
        body.set("params", mapper.createObjectNode());
        return webClient.post()
                .bodyValue(body)
                .retrieve()
                .bodyToMono(String.class)
                .timeout(Duration.ofMillis(timeoutMs))
                .onErrorResume(e -> Mono.empty())
                .then();
    }

    public String serverName() {
        return serverName;
    }
}
