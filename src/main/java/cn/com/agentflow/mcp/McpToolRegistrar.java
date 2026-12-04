package cn.com.agentflow.mcp;

import cn.com.agentflow.config.AgentFlowProperties;
import cn.com.agentflow.tool.ToolHandler;
import cn.com.agentflow.tool.ToolMeta;
import cn.com.agentflow.tool.ToolRegistry;
import cn.com.agentflow.tool.ToolResult;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.Locale;

/**
 * MCP 远端工具注册器：启动时拉取 tools/list，转成 {@link ToolMeta} 注册进 {@link ToolRegistry}。
 *
 * <p>三个设计约束：
 * <ol>
 *   <li>与 @Tool 扫描的先后顺序不承载正确性：两者都写同一个 ConcurrentHashMap，
 *       {@code registerDynamic} 用 putIfAbsent 且工具名统一带 {@code mcp_} 前缀。
 *       {@code @Order(LOWEST_PRECEDENCE)} 只是尽量排后，便于启动日志先出现本地工具。</li>
 *   <li>任何失败都只告警不抛异常：MCP Server 不可用不能拖垮整个应用启动。</li>
 *   <li>工具名统一加 {@code mcp_<server>_} 前缀，避免与本地工具重名，也方便按来源排查。</li>
 * </ol>
 */
@Slf4j
@Component
@Order(Ordered.LOWEST_PRECEDENCE)
@RequiredArgsConstructor
public class McpToolRegistrar implements SmartInitializingSingleton {

    private final AgentFlowProperties props;
    private final ToolRegistry registry;
    private final ObjectMapper mapper;

    @Override
    public void afterSingletonsInstantiated() {
        AgentFlowProperties.Mcp config = props.getMcp();
        if (!config.isEnabled()) {
            return;
        }
        if (config.getServers().isEmpty()) {
            log.warn("agentflow.mcp.enabled=true 但未配置任何 server，跳过");
            return;
        }
        for (AgentFlowProperties.Server server : config.getServers()) {
            try {
                register(server, config);
            } catch (Exception e) {
                log.warn("MCP Server 接入失败，跳过（不影响本地工具）: server={} err={}",
                        server.getName(), e.toString());
            }
        }
    }

    private void register(AgentFlowProperties.Server server, AgentFlowProperties.Mcp config) {
        if (server.getName() == null || server.getName().isBlank()
                || server.getUrl() == null || server.getUrl().isBlank()) {
            log.warn("MCP Server 配置不完整（name/url 必填），跳过");
            return;
        }
        long timeoutMs = server.getTimeoutMs() > 0 ? server.getTimeoutMs() : config.getTimeoutMs();
        int riskLevel = riskLevel(server, config);
        McpClient client = new McpClient(server.getName(), server.getUrl(), server.getApiKey(),
                timeoutMs, mapper);

        List<JsonNode> remoteTools;
        try {
            remoteTools = client.listTools().block(Duration.ofMillis(timeoutMs + 2000));
        } catch (Exception e) {
            throw new McpException("tools/list 失败: " + e.getMessage(), e);
        }
        if (remoteTools == null || remoteTools.isEmpty()) {
            log.warn("MCP Server 未返回任何工具: server={}", server.getName());
            return;
        }

        int registered = 0;
        int limit = Math.max(1, config.getMaxToolsPerServer());
        for (JsonNode tool : remoteTools) {
            if (registered >= limit) {
                log.warn("MCP Server 工具数超过上限 {}，其余跳过: server={}", limit, server.getName());
                break;
            }
            String remoteName = tool.path("name").asText("");
            if (remoteName.isBlank()) {
                continue;
            }
            ToolMeta meta = new ToolMeta(
                    localName(server.getName(), remoteName),
                    description(server.getName(), remoteName, tool),
                    schema(tool),
                    riskLevel,
                    (int) Math.min(Integer.MAX_VALUE, timeoutMs),
                    handler(client, remoteName, timeoutMs));
            if (registry.registerDynamic(meta)) {
                registered++;
            }
        }
        log.info("MCP Server 接入完成: server={} registered={}/{}", server.getName(),
                registered, remoteTools.size());
    }

    private ToolHandler handler(McpClient client, String remoteName, long timeoutMs) {
        return (args, ctx) -> {
            try {
                JsonNode result = client.callTool(remoteName, args)
                        .block(Duration.ofMillis(timeoutMs + 1000));
                if (result == null) {
                    return ToolResult.fail("MCP_EMPTY_RESULT", "MCP 工具无返回: " + remoteName);
                }
                if (result.path("isError").asBoolean(false)) {
                    return ToolResult.fail("MCP_TOOL_ERROR", result.toString());
                }
                return ToolResult.ok(result);
            } catch (Exception e) {
                return ToolResult.fail("MCP_CALL_FAILED", e.getMessage());
            }
        };
    }

    /** 远端工具名不可信：统一小写、非 [a-z0-9_] 替换为下划线，并加来源前缀 */
    static String localName(String serverName, String remoteName) {
        String raw = "mcp_" + serverName + "_" + remoteName;
        String normalized = raw.toLowerCase(Locale.ROOT)
                .replaceAll("[^a-z0-9_]", "_")
                .replaceAll("_+", "_");
        normalized = normalized.replaceAll("^_+|_+$", "");
        if (!normalized.matches("^[a-z].*")) {
            normalized = "mcp_" + normalized;
        }
        return normalized.length() > 64 ? normalized.substring(0, 64) : normalized;
    }

    private String description(String serverName, String remoteName, JsonNode tool) {
        String desc = tool.path("description").asText("");
        if (desc.isBlank()) {
            desc = remoteName;
        }
        return "[MCP:" + serverName + "] " + desc;
    }

    /** 远端 inputSchema 缺失时给一个空 object schema，保证 ToolExecutor 校验不 NPE */
    private JsonNode schema(JsonNode tool) {
        JsonNode schema = tool.path("inputSchema");
        if (schema.isObject()) {
            return schema;
        }
        ObjectNode empty = mapper.createObjectNode();
        empty.put("type", "object");
        empty.set("properties", mapper.createObjectNode());
        return empty;
    }

    private int riskLevel(AgentFlowProperties.Server server, AgentFlowProperties.Mcp config) {
        int level = server.getRiskLevel() != null ? server.getRiskLevel() : config.getDefaultRiskLevel();
        return Math.max(1, Math.min(3, level));
    }
}
