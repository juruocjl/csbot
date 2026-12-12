import nonebot
from nonebot.adapters.onebot.v11 import Adapter as OneBotAdapter
from pathlib import Path
import importlib.util
import sys

from nonebot import logger
from nonebot.log import default_format
logger.add("app.log", level="INFO", format=default_format, rotation="1 week")
logger.add("err.log", level="ERROR", format=default_format, rotation="1 week")


def _install_error_alert_sink() -> None:
    """注册 ERROR -> Matrix 告警 Sink；未配置 CSBOT_ERROR_ALERT_URL 时静默跳过。

    这里按文件路径加载，避免在 ``nonebot.init()`` 之前导入 ``plugins.utils``
    插件包（它会连数据库并读取插件配置）。告警子系统自身的故障绝不能阻断
    主程序启动。
    """
    path = Path(__file__).resolve().parent / "plugins" / "utils" / "error_alert.py"
    try:
        spec = importlib.util.spec_from_file_location("csbot_error_alert", path)
        if spec is None or spec.loader is None:
            raise RuntimeError(f"cannot load {path}")
        module = importlib.util.module_from_spec(spec)
        sys.modules.setdefault("csbot_error_alert", module)
        spec.loader.exec_module(module)
        module.install_error_alert_sink(logger)
    except Exception as exc:  # noqa: BLE001 - 告警不可用不应影响 Bot 启动
        logger.warning(f"error alert sink disabled: {type(exc).__name__}: {exc}")


_install_error_alert_sink()


nonebot.init()
 
driver = nonebot.get_driver()
driver.register_adapter(OneBotAdapter)
 
nonebot.load_plugin(Path("plugins") / "blocker")
nonebot.load_plugin(Path("plugins") / "models")
nonebot.load_plugin(Path("plugins") / "utils")
nonebot.load_plugin(Path("plugins") / "runtime_config")
nonebot.load_plugin(Path("plugins") / "major_hw")
nonebot.load_plugin(Path("plugins") / "hltv_watcher")
nonebot.load_plugin(Path("plugins") / "market")
nonebot.load_plugin(Path("plugins") / "admin_tool")
nonebot.load_plugin(Path("plugins") / "live_watcher")
nonebot.load_plugin(Path("plugins") / "cs_db_val")
nonebot.load_plugin(Path("plugins") / "cs_db_upd")
nonebot.load_plugin(Path("plugins") / "cs_img")
nonebot.load_plugin(Path("plugins") / "chat_history")
nonebot.load_plugin(Path("plugins") / "allmsg")
nonebot.load_plugin(Path("plugins") / "fudu")
nonebot.load_plugin(Path("plugins") / "wordcloud")
nonebot.load_plugin(Path("plugins") / "pic")
nonebot.load_plugin(Path("plugins") / "cs_ai")
nonebot.load_plugin(Path("plugins") / "birthday")
nonebot.load_plugin(Path("plugins") / "cs_report")
nonebot.load_plugin(Path("plugins") / "cs_server")
nonebot.load_plugin(Path("plugins") / "cs_watcher")
nonebot.load_plugin(Path("plugins") / "cs")
nonebot.load_plugin(Path("plugins") / "ts")
nonebot.load_plugin(Path("plugins") / "small_funcs")
nonebot.load_plugin(Path("plugins") / "time_location")
nonebot.load_plugin(Path("plugins") / "steam_guard")
nonebot.load_plugin(Path("plugins") / "fish_emoji_like")

nonebot.load_plugin("nonebot_plugin_memes")

nonebot.load_from_toml("pyproject.toml")

if __name__ == "__main__":
    nonebot.run()
