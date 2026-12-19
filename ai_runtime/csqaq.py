"""Host-side CSQAQ bridge shared by DSH tools and the Python sandbox broker.

The concrete request core lives in ``plugins/market`` so it reuses the exact
ApiToken, global 1 QPS throttle lock, 429 retry and IP rebind state already used
by the market scheduler. Import lazily: scripts that never query CSQAQ do not
need NoneBot to be initialized.
"""


async def csqaq_api_call(method: str = "GET", path: str = "", params=None, body=None):
    try:
        from plugins.market import csqaq_api_call as host_call
    except Exception:
        raise ValueError(
            "CSQAQ API 暂时不可用：market 插件尚未加载，请稍后重试。"
        ) from None
    return await host_call(method=method, path=path, params=params, body=body)
