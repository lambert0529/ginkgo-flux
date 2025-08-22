

# ginkgo-flux

## 介绍
ginkgo-flux 是一个基于 Spring WebFlux 封装的流式请求工具包，旨在简化使用响应式编程模型进行 HTTP 通信的过程。它提供了通用的 WebClientTemplate 类，用于发起同步和异步的 HTTP 请求，支持流式响应处理、请求重试、日志记录以及连接池配置等特性。

## 软件架构
该项目基于 Spring WebFlux 和 Reactor 模型构建，采用模块化设计，主要模块包括：

- **flux-webclient**: 提供 WebClientTemplate 类，封装了 WebClient 的创建和使用，支持通用请求逻辑。
- **flux-openai**: 展示如何基于 WebClientTemplate 构建 OpenAI API 客户端，支持普通请求和流式聊天请求。
- **flux-stream-mock**: 提供流式数据服务，用于模拟流式响应场景。
- **flux-bom**: 提供统一依赖管理模块。

## 安装教程
1. 确保安装了 Java 17 或以上版本。
2. 在项目中引入所需的模块（flux-webclient、flux-openai 或 flux-stream-mock）。
3. 如果使用 Maven，请在 `pom.xml` 中添加模块依赖。
4. 配置 `application.yml` 中的 WebClient 和 API 参数。

## 使用说明

### WebClientTemplate 基本用法
WebClientTemplate 是项目的核心类，提供了多种方法用于发送 HTTP 请求：
```java
@Autowired
private WebClientTemplate webClientTemplate;

public void exampleUsage() {
    // GET 请求示例
    webClientTemplate.get("https://example.com/data", String.class, headers).subscribe(response -> {
        System.out.println("GET Response: " + response);
    });

    // POST 请求示例
    String requestBody = "{\"key\":\"value\"}";
    webClientTemplate.post("/api/post", requestBody, String.class).subscribe(response -> {
        System.out.println("POST Response: " + response);
    });

    // 流式请求示例
    webClientTemplate.getFlux("/api/stream", String.class, headers).subscribe(data -> {
        System.out.println("Stream Data: " + data);
    });
}
```

### OpenAI 流式聊天
flux-openai 模块支持与 OpenAI API 的流式交互：
```java
@PostMapping(value = "/chat/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
public Flux<String> streamChat(@RequestBody ChatRequest request) {
    return openAIService.streamChat(request.getMessage());
}
```

## 参与贡献
1. Fork 本仓库。
2. 新建 Feat_xxx 分支。
3. 提交改进或新功能。
4. 创建 Pull Request。

## 特技
1. 通过 Readme_XXX.md 文件支持多语言文档。
2. 了解更多 Gitee 特性，请访问 [Gitee 官方博客](https://blog.gitee.com)。
3. 探索 Gitee 上的开源项目，请访问 [https://gitee.com/explore](https://gitee.com/explore)。
4. 了解 Gitee 最有价值开源项目，请访问 [GVP](https://gitee.com/gvp)。
5. 如需帮助，请参考 Gitee 官方手册 [https://gitee.com/help](https://gitee.com/help)。
6. 了解 Gitee 会员风采，请访问 [Gitee Stars](https://gitee.com/gitee-stars/)。