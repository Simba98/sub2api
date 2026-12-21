# Magpie Factory 402 自动恢复

在 API Key 账号的备注中加入 `[MAGPIE_UPSTREAM]`（不区分大小写），保存后对新请求生效。只用于可信的 Magpie 网关；账号 `base_url` 填网关根地址或以 `/v1` 结尾的地址，须符合现有出站 URL 策略。使用该账号自己的 Gateway Key，需开启 Quotas 权限并且只绑定一个 Factory 账户。无需额外密钥、指纹或后端定时任务。

仅当 HTTP 402 错误包含 `Factory: You've reached your … standard usage limit`（5-hour / weekly / monthly）时生效。OpenAI 普通与直通请求立即尝试切换到其他可用账号，不等待配额查询。此标记对匹配的错误优先于池模式及自定义错误规则。其他 402 仍按原有规则处理。

后台按账号合并并发请求，先写入 10 秒原生限流，再访问 `/v1/magpie/quotas`。若缓存超过 60 秒或没有可用窗口，最多再读两次 `?kept=1`，总查询时限 5 秒。仅精确匹配 `5 hours`、`7 days`、`30 days`，取 `used >= 100` 且 `resetsAt` 在未来的窗口中最晚时间加 10 秒。不会缩短已有的更晚限流。查询失败、匹配不唯一或无有效重置时间时冷却 5 分钟，并记录 `magpie_factory_quota_unavailable`。

检查账号的 `rate_limit_reset_at` 确认恢复时间。到期后仍须满足原有调度条件；不会启用手动停用的账号，不会清理历史 error。移除备注标记可停止后续处理，不会清除已写入的限流。
