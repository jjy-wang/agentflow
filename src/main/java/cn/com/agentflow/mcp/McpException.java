package cn.com.agentflow.mcp;

/** MCP 调用失败：连接失败、超时、JSON-RPC error 统一包装 */
public class McpException extends RuntimeException {
    public McpException(String message) {
        super(message);
    }

    public McpException(String message, Throwable cause) {
        super(message, cause);
    }
}
