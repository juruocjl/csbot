"""NoneBot-facing orchestration; no second conversation-history implementation."""
import asyncio
from contextlib import ExitStack
import json
import os
from pathlib import Path
import re
import tempfile
import weakref
import time
import uuid
from datetime import datetime
from zoneinfo import ZoneInfo

import msgpack
from sqlalchemy import text

from .context import catch_up,fetch_block
from .data import DataBroker
from .group import GroupKnowledge, CALLS as GROUP_CALLS
from .image_identity import with_image_identities
from .image_send import MAX_SEND_IMAGES_PER_TURN
from .media import media_cache
from .runner import run_dsh,scope_key
from .store import state_store
from .style import instruction
from .usage import record_usage_for_run
from .events import publish

LOCKS=weakref.WeakValueDictionary()


def session_title(channel,gid,uid):
    """Readable DSH WebUI sidebar label for this conversation's workspace."""
    if channel=="qq":
        return f"QQ群 {gid}"
    if channel=="memory":
        return f"记忆学习 {gid}"
    if channel=="birthday":
        return f"生日祝福 {gid}"
    if channel=="report":
        return f"群报告 {gid}"
    if channel=="web":
        return f"网页 {gid}/{uid}"
    return ""


def recent_scope_image_paths(store, scope, leases, *, cache=None, limit=8):
    """Authorize only this scope's own recent images, so "改一下刚画的图" works.

    Runs strictly per `scope`, so a group or personal conversation can never
    inherit another chat's generated images.
    """
    cache=cache or media_cache()
    paths=[]
    seen=set()
    for row_img in store.rows(
        "SELECT ri.digest FROM run_images ri JOIN runs r ON r.id=ri.run_id "
        "WHERE r.scope=? ORDER BY ri.rowid DESC LIMIT 16",
        (scope,),
    ):
        digest=row_img["digest"]
        if digest in seen:
            continue
        seen.add(digest)
        try:
            info=cache.info(digest)
        except ValueError:
            continue
        if info.get("full_status")=="available" and info.get("full_path"):
            try:
                leases.enter_context(cache.lease(digest))
            except FileNotFoundError:
                continue
            paths.append(info["full_path"])
            if len(paths)>=limit:
                break
    return paths


def register(chat_id,gid,uid,prompt,channel="qq",conversation="default",*,scope_override: str | None = None):
    store=state_store()
    if scope_override is not None:
        if not re.fullmatch(r'[a-f0-9]{64}', scope_override):
            raise ValueError("invalid scope override")
        scope=scope_override
    else:
        scope=scope_key(channel,gid,uid,conversation)
    row=store.get_run(chat_id)
    if row:
        if (row["scope"],row["group_id"],row["user_id"]) != (scope,gid,uid):
            raise ValueError("run identity mismatch")
        return row
    if store.rows("SELECT count(*) AS n FROM runs WHERE status IN ('queued','running')")[0]["n"]>=8:
        raise ValueError("AI 队列已满，稍后再试")
    store.register_run(chat_id,scope,gid,uid,channel,prompt)
    from .events import prune
    prune()
    publish(chat_id,{'type':'request','text':prompt,'channel':channel})
    publish(chat_id,{'type':'status','status':'queued'})
    return store.get_run(chat_id)


async def authorized_image(factory,gid,image_id):
    value=str(image_id).removeprefix("img_")
    if not re.fullmatch(r"[a-f0-9]{12,64}",value):
        raise ValueError("invalid image identifier")
    short=value[:16]
    async with factory() as session:
        result=await session.execute(text('''SELECT g.data FROM groupmsg g JOIN chat_message_index m ON m.record_id=g.id
            WHERE m.group_id=:gid AND m.has_image=true AND m.plain_text LIKE :pattern LIMIT 50'''),
            {"gid":gid,"pattern":f"%[image:{short}]%"})
        hashes=set()
        metadata={}
        for blob in result.scalars():
            for segment in msgpack.unpackb(blob,raw=False):
                if segment[0]=="imagev2" and str(segment[1]).startswith(value): hashes.add(str(segment[1]))
                if segment[0]=="image_meta" and str(segment[1].get('image_id','')).startswith(value):
                    metadata[segment[1]['image_id']]=segment[1]
    if len(hashes)+len(metadata)!=1:
        raise ValueError("image not found or identifier ambiguous in this group")
    if metadata:
        from .image_archive import resource_info
        return await asyncio.to_thread(resource_info,next(iter(metadata.values())))
    return media_cache().info(hashes.pop())


async def ask(*,chat_id,gid,uid,prompt,persona,channel,conversation,model,endpoint,api_key,
              factory,chat_history,archive,guard=None,vision=False,thinking=False,
              openai_proxy_url: str | None = None, image_model: str | None = None,
              search_url: str = "", search_api_key: str = "",
              aux_url: str = "", aux_api_key: str = "", aux_model: str = "",
              enable_image_gen: bool | None = None, usage_scene: str = "",
              share_group_memory_readonly: bool = False, base_persona: str = "auto",
              scope_override: str | None = None, extra_context: str = ""):
    store=state_store()
    row=register(chat_id,gid,uid,prompt,channel,conversation,scope_override=scope_override)
    if row["status"]=="completed": return row["response"]
    if row["status"] not in {"queued"}:
        raise ValueError("该请求已处理或中断，请查看记录后重新发送")
    scope=row["scope"]
    lock=LOCKS.setdefault(scope,asyncio.Lock())
    async with lock:
        # Recheck after waiting: a duplicate HTTP/task dispatch must not run twice.
        if store.get_run(chat_id)["status"]!="queued":
            raise ValueError("request already consumed")
        try:
            await archive(chat_id,"user",prompt,None,None,False)
            broker=DataBroker(factory,gid,Path(os.environ["CS_AI_GAME_DB"]) if os.getenv("CS_AI_GAME_DB") else None)
            # 群文件下载目录按轮临时创建：放在本轮 scope 目录内（与 workspace 同级），
            # 避开 systemd PrivateTmp 的私有 /tmp；轮次结束（含异常）自动彻底清理。
            scope_root=Path(os.getenv("CS_AI_STATE_DIR","data/ai")).resolve()/"scopes"/scope
            scope_root.mkdir(parents=True,exist_ok=True)
            os.chmod(scope_root,0o700)
            with ExitStack() as leases, tempfile.TemporaryDirectory(
                    prefix="csbot-files-",dir=scope_root) as turn_files_raw:
                turn_files=Path(turn_files_raw)
                os.chmod(turn_files,0o755)
                group=GroupKnowledge(broker,cache=media_cache(),files_dir=turn_files,factory=factory)
                pinned=set()
                def pin_image(image):
                    digest=image['image_id']
                    if image['full_path'] and digest not in pinned:
                        if len(pinned)>=20: raise ValueError('image budget exhausted (20 per turn)')
                        if image.get('storage') != 'resource':
                            leases.enter_context(media_cache().lease(digest))
                        pinned.add(digest)
                    return image
                group.pin_image=pin_image
                async def dispatch(request):
                    method=request.get("method")
                    if method=='catalog':
                        return (await broker.dispatch(request)) | {'group_calls': GROUP_CALLS}
                    if method=='call' and request.get('name') in GROUP_CALLS:
                        result=await group.call(request['name'],request.get('params',{}))
                        return pin_image(result) if request['name']=='member_avatar' else result
                    if method=="search":
                        allowed={"users","time_start","time_end","strict_time_end","limit"}
                        filters=request.get("filters",{})
                        if set(filters)-allowed: raise ValueError("unknown search filter")
                        return json.loads(await chat_history.search_chat_spans(gid,str(request.get("query",""))[:2000],**filters))
                    if method=="block": return await fetch_block(factory,store,gid,request["id"])
                    if method=="image":
                        image=await authorized_image(factory,gid,request["id"])
                        return pin_image(await with_image_identities(image,broker,group))
                    return await broker.dispatch(request)
                if channel=="memory":
                    # /ai-memory learn request: a normal AI turn that may write
                    # Markdown notes, never touches the QQ chat cursor.
                    context,cutoff=("来自 /ai-memory 网页的学习记忆/修改请求；请自主结合笔记与证据判断是否采纳。"
                                    + "\n" + extra_context),0
                elif channel=="qq":
                    context,cutoff=await catch_up(factory,store,gid,scope)
                elif channel=="birthday":
                    # Same DSH/persona/toolchain as normal chat, but this turn
                    # only reads the group's Markdown notes and never writes
                    # new memories or advances the group chat cursor.
                    context,cutoff=("自动生日祝福任务；已只读挂载本群长期记忆笔记，请先全面检索与该群友相关的记忆、"
                                    "聊天记录和游戏数据再编写纯文本群公告，不提炼新记忆。"),0
                elif channel=="web":
                    context,cutoff=("网页个人对话；需要群资料时主动检索，不把网页内容写入群记忆。"
                                    + (("\n\n"+extra_context) if extra_context else "")),0
                else:
                    context,cutoff="自动报告任务；不提炼长期记忆。",0
                from .openai_support import is_openai_endpoint
                from .persona import resolve_base_persona
                route_provider="openai" if is_openai_endpoint(endpoint) else "deepseek-official"
                resolved_base_persona=resolve_base_persona(base_persona,provider=route_provider,model=model)
                context="本轮表达风格："+instruction(persona,base_persona=resolved_base_persona)+"\n服务端确认的本轮身份："+json.dumps({"channel":channel,"group_id":gid,"user_id":uid,"persona_this_turn":persona,"base_persona_this_turn":resolved_base_persona,
                    "current_time":datetime.now(ZoneInfo("Asia/Shanghai")).isoformat()},ensure_ascii=False)+"\n"+context
                store.execute("UPDATE runs SET cutoff=? WHERE id=?",(cutoff,chat_id))
                async def started():
                    store.execute("UPDATE runs SET status='running' WHERE id=?",(chat_id,))
                    publish(chat_id,{'type':'status','status':'running','thinking_enabled':thinking})
                async def images(values):
                    # Shared hard cap for every delivery path (send_image calls
                    # accumulate across the turn); the runner also enforces its
                    # own 10-image / 40 MiB send budget.
                    if len(store.rows('SELECT id FROM run_images WHERE run_id=?',(chat_id,)))+len(values)>MAX_SEND_IMAGES_PER_TURN:
                        raise ValueError('每轮最多发送 10 张图片')
                    persisted_paths=[]
                    for value in values:
                        digest=media_cache().put(Path(value['path']).read_bytes(),private=True)
                        # Hold the lease for the whole turn: the model may edit
                        # this image again before the reply is composed.
                        leases.enter_context(media_cache().lease(digest))
                        info=media_cache().info(digest)
                        if info.get('full_path'): persisted_paths.append(info['full_path'])
                        image_id=uuid.uuid4().hex
                        store.execute('INSERT INTO run_images(id,run_id,digest,caption) VALUES(?,?,?,?)',
                                      (image_id,chat_id,digest,value['caption']))
                        publish(chat_id,{'type':'image','id':image_id,'caption':value['caption']})
                    return persisted_paths
                recent_image_paths=recent_scope_image_paths(store,scope,leases)
                memory_source_dir=None
                if gid and (share_group_memory_readonly or channel=="birthday"):
                    # The group conversation scope owns the group's Markdown
                    # notes; read them read-only instead of this turn's own.
                    memory_source_dir=(Path(os.getenv("CS_AI_STATE_DIR","data/ai")).resolve()
                                       /"scopes"/scope_key("qq",gid,"")/"notes")
                if channel=="memory" and enable_image_gen is None:
                    enable_image_gen=False
                effective_image_gen = False if (channel=="birthday" and enable_image_gen is None) else enable_image_gen
                effective_usage_scene = usage_scene or (
                    "birthday_wish" if channel=="birthday"
                    else "memory_learn" if channel=="memory" or (channel=="web" and extra_context)
                    else "")
                result=await run_dsh(scope=scope,text=f"QQ用户 {uid}：{prompt}" if uid else prompt,
                    context=context,model=model,endpoint=endpoint,api_key=api_key,dispatch=dispatch,
                    read_paths=recent_image_paths,
                    remember=channel in {"qq","web","memory"},vision=vision,thinking=thinking,
                    guard=guard if channel not in {"web","memory"} else None,
                    run_id=chat_id,on_event=lambda event:publish(chat_id,event),on_images=images,on_started=started,
                    openai_proxy_url=openai_proxy_url,image_model=image_model,
                    search_url=search_url,search_api_key=search_api_key,
                    aux_url=aux_url,aux_api_key=aux_api_key,aux_model=aux_model,
                    memory_source_dir=memory_source_dir,
                    read_only_memory=bool(memory_source_dir is not None),
                    usage_scene=effective_usage_scene,enable_image_gen=effective_image_gen,
                    enable_image_send=(channel in {"qq", "web"}),
                    session_title=session_title(channel,gid,uid),
                    files_dir=turn_files,
                    base_persona=base_persona,
                    on_usage=lambda item: record_usage_for_run(store,run_id=chat_id,channel=channel,group_id=gid,item=item,publish_fn=publish))
                output="\n\n".join(item["content"] for item in result["messages"])
                if not output.strip():
                    generated=store.rows('SELECT id FROM run_images WHERE run_id=?',(chat_id,))
                    if generated:
                        output="图片已发送。"
                if not output.strip(): raise RuntimeError("model returned no public answer")
                # Legacy record compatibility; detailed native events use scoped SSE access.
                for event in result["tools"]:
                    await archive(chat_id,"tool",json.dumps(event,ensure_ascii=False)[:24000],None,None,False)
                await archive(chat_id,"assistant",output,None,None,True)
                store.execute("UPDATE runs SET status='completed',response=? WHERE id=?",(output,chat_id))
                publish(chat_id,{'type':'final','text':output})
                publish(chat_id,{'type':'status','status':'completed'})
                if channel=="qq":
                    store.execute("INSERT INTO scopes(id,cursor) VALUES(?,?) ON CONFLICT(id) DO UPDATE SET cursor=max(cursor,excluded.cursor)",(scope,cutoff))
                return output
        except BaseException as exc:
            store.execute("UPDATE runs SET status='interrupted',error=? WHERE id=?",(type(exc).__name__,chat_id))
            publish(chat_id,{'type':'status','status':'interrupted'})
            await archive(chat_id,"assistant","这次没能完成查询，记录已保留，可以稍后重试。",None,None,True)
            raise
