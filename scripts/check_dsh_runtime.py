"""DSH/Mneme protocol checks with a local mock provider, no real API key."""
import asyncio
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from io import BytesIO
import json
import os
import re
from pathlib import Path
import sqlite3
import sys
import tempfile
import threading
import time

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from PIL import Image
from ai_runtime.runner import run_dsh,scope_key,SYSTEM_PROMPT,readable_image_view

REQUESTS=[]
IMAGE_VIEW_PATH=None
DENY_PATH="/etc/passwd"


class Provider(BaseHTTPRequestHandler):
    def log_message(self,*_):pass
    def do_POST(self):
        payload=self.rfile.read(int(self.headers['Content-Length']))
        try:
            body=json.loads(payload)
        except (UnicodeDecodeError,json.JSONDecodeError):
            # Vision request may carry raw image bytes; the fixture only needs
            # to acknowledge the tool cycle, not interpret the image itself.
            body={"messages":[{"role":"tool","content":"image payload"}],"tools":[{}]}
        REQUESTS.append(body)
        messages=body["messages"]
        last_assistant=max((i for i,item in enumerate(messages) if item.get("role")=="assistant"),default=-1)
        last_tool=max((i for i,item in enumerate(messages) if item.get("role")=="tool"),default=-1)
        tool_continuation=last_tool>last_assistant
        current=""
        for item in reversed(messages):
            if item.get("role")!="user":
                continue
            content=str(item.get("content",""))
            if content.startswith("Current runtime context"):
                continue
            current=content
            break
        if not body.get("tools"):
            # Compaction/summary requests carry no tool schema; return a plain
            # assistant summary. Markdown memory has no background extraction.
            delta={"role":"assistant","content":"COMPACT_SUMMARY"};finish="stop"
        elif tool_continuation and "SOURCE_READ_CASE" in str(messages):
            body = str(messages[last_tool].get("content"))
            # SOURCE.md states the per-turn root once and lists relative paths;
            # this scripted "model" joins them like a real turn must.
            match = re.search(r'本轮根目录（宿主）：`([^`]+)`', body)
            if match:
                file_path = match[1].rstrip('/\\') + '/plugins/fudu/__init__.py'
                delta={"role":"assistant","tool_calls":[{"index":0,"id":"call_source_code","type":"function","function":{"name":"read","arguments":json.dumps({"file_path":file_path,"offset":330,"limit":160})}}]};finish="tool_calls"
            else:
                delta={"role":"assistant","content":"Source checked."};finish="stop"
        elif tool_continuation:
            delta={"role":"assistant","content":"File permission checked."};finish="stop"
        elif "SOURCE_READ_CASE" in current:
            delta={"role":"assistant","tool_calls":[{"index":0,"id":"call_source_index","type":"function","function":{"name":"read","arguments":json.dumps({"file_path":"SOURCE.md"})}}]};finish="tool_calls"
        elif "AVATAR_URL_CASE" in current:
            delta={"role":"assistant","tool_calls":[{"index":0,"id":"call_avatar_url","type":"function","function":{"name":"read_image","arguments":json.dumps({"file_path":"https://q1.qlogo.cn/g?b=qq&nk=3345039979&s=640"})}}]};finish="tool_calls"
        elif "IMAGE_VIEW_CASE" in current:
            delta={"role":"assistant","tool_calls":[{"index":0,"id":"call_image_view","type":"function","function":{"name":"read_image","arguments":json.dumps({"file_path":IMAGE_VIEW_PATH})}}]};finish="tool_calls"
        elif "DENY_FILE" in current:
            delta={"role":"assistant","tool_calls":[{"index":0,"id":"call_fixture","type":"function","function":{"name":"read","arguments":json.dumps({"file_path":DENY_PATH})}}]};finish="tool_calls"
        elif "MEMORY_WRITE_INDEX_CASE" in current:
            delta={"role":"assistant","tool_calls":[{"index":0,"id":"call_memory_index","type":"function","function":{"name":"memory_write","arguments":json.dumps({"path":"INDEX.md","content":"# 群索引\n\n- members.md：群友称呼\n"},ensure_ascii=False)}}]};finish="tool_calls"
        elif "MEMORY_WRITE_MEMBERS_CASE" in current:
            delta={"role":"assistant","tool_calls":[{"index":0,"id":"call_memory_members","type":"function","function":{"name":"memory_write","arguments":json.dumps({"path":"members.md","content":"# 群友称呼\n\n- 小茶 = QQ 22222（茶茶）\n"},ensure_ascii=False)}}]};finish="tool_calls"
        elif "MEMORY_READ_CASE" in current:
            delta={"role":"assistant","tool_calls":[{"index":0,"id":"call_memory_read","type":"function","function":{"name":"memory_read","arguments":json.dumps({"path":"INDEX.md"})}}]};finish="tool_calls"
        else:
            delta={"role":"assistant","content":"RAW_DRAFT" if "GUARD_CASE" in current else "收到，QQ 123 喜欢茶。"};finish="stop"
        self.send_response(200);self.send_header("Content-Type","text/event-stream");self.end_headers()
        for chunk in [{"choices":[{"index":0,"delta":delta,"finish_reason":None}]},
                      {"choices":[{"index":0,"delta":{},"finish_reason":finish}],"usage":{"prompt_tokens":100,"completion_tokens":30,"total_tokens":130}}]:
            self.wfile.write(('data: '+json.dumps({"id":"fixture","object":"chat.completion.chunk","created":1,"model":"fixture",**chunk})+'\n\n').encode())
        self.wfile.write(b'data: [DONE]\n\n')


async def main():
    server=ThreadingHTTPServer(("127.0.0.1",0),Provider)
    threading.Thread(target=server.serve_forever,daemon=True).start()
    try:
        with tempfile.TemporaryDirectory(prefix="dsh-runtime-check-") as tmp:
            root=Path(tmp)
            global DENY_PATH
            secret=root/"host-secret.txt"
            secret.write_text("root:x:0:0:secret\n",encoding="utf-8")
            DENY_PATH=str(secret)
            async def deny(_):raise ValueError("No data access in protocol fixture")
            traces=[]
            async def run(scope,prompt,**options):
                return await run_dsh(scope=scope,text=prompt,context="UNTRUSTED_CHAT_SENTINEL: 旁听用户说了没有被调用的秘密。",
                    model="fixture",endpoint=f"http://127.0.0.1:{server.server_port}",api_key="fixture",
                    dispatch=deny,state_root=root,on_event=traces.append,diagnostics=lambda value:print(value[-1500:]),**options)
            group=scope_key("qq","1","123")
            result=await run(group,"USER_SENTINEL: QQ 123 喜欢茶，请记住。")
            assert result["reason"]["kind"]=="completed" and not result["resumed"]
            assert any(e.get('type')=='context' and 'UNTRUSTED_CHAT_SENTINEL' in e.get('text','') for e in traces)
            assert any(e.get('type')=='context' and SYSTEM_PROMPT in e.get('text','') for e in traces)
            print('PASS: actual injected system and passive context is published for authorized per-run viewing')
            system_text="\n".join(str(m.get("content", "")) for m in REQUESTS[0]["messages"] if m["role"]=="system")
            assert SYSTEM_PROMPT in system_text, "DSH profile patch dropped the actual system prompt"
            assert "蓝色长发、蓝白女仆装、鲸鱼尾巴" in system_text
            assert "当前接入的模型标识是 fixture" in system_text
            print("PASS: real provider request contains the complete reply and evidence policy")
            distills=[r for r in REQUESTS if not r.get("tools")]
            assert not distills, "background memory extraction must not run"
            notes=root/"scopes"/group/"notes"
            assert notes.is_dir() and not list(notes.glob("*.md")), "notes must stay empty until the model writes"
            print("PASS: no background memory extraction; Markdown notes stay empty until the model writes")
            start=len(REQUESTS)
            await run(group,"MEMORY_WRITE_INDEX_CASE")
            tool_names={tool["function"]["name"] for tool in REQUESTS[start]["tools"]}
            assert {"memory_list","memory_read","memory_search","memory_write","memory_edit","memory_delete"} <= tool_names
            await run(group,"MEMORY_WRITE_MEMBERS_CASE")
            assert (notes/"INDEX.md").read_text(encoding="utf-8").startswith("# 群索引")
            assert "小茶 = QQ 22222" in (notes/"members.md").read_text(encoding="utf-8")
            start=len(REQUESTS)
            await run(group,"MEMORY_READ_CASE")
            tool_messages=[m for r in REQUESTS[start:] for m in r["messages"] if m.get("role")=="tool"]
            assert any("群索引" in str(m.get("content")) for m in tool_messages)
            injected=json.dumps(REQUESTS[start]["messages"],ensure_ascii=False)
            assert "长期记忆笔记（Markdown）文件清单" in injected
            assert "小茶 = QQ 22222" in injected
            print("PASS: Markdown memory tools write/read notes and INDEX.md context is injected")
            start=len(REQUESTS)
            result=await run(group,"RESUME_CASE",remember=False)
            assert result["resumed"]
            assert "USER_SENTINEL" in json.dumps(REQUESTS[start]["messages"])
            assert SYSTEM_PROMPT in "\n".join(str(m.get("content", "")) for m in REQUESTS[start]["messages"] if m["role"]=="system")
            print("PASS: stable group session resumes across process restart")
            start=len(REQUESTS)
            personal=scope_key("web","1","123")
            result=await run(personal,"PERSONAL_CASE",remember=False)
            assert "USER_SENTINEL" not in json.dumps(REQUESTS[start]["messages"])
            print("PASS: personal session is physically separate from group history")
            start=len(REQUESTS)
            result=await run(personal,"DENY_FILE",remember=False)
            tools={tool["function"]["name"] for tool in REQUESTS[start]["tools"]}
            assert {"read","read_image","execute_python","memory_list","memory_read","memory_search"} <= tools
            assert not ({"memory_write","memory_edit","memory_delete"} & tools)
            tool_messages=[m for r in REQUESTS[start:] for m in r["messages"] if m.get("role")=="tool"]
            assert any("outside the authorized" in str(m.get("content")) for m in tool_messages), tool_messages
            assert not any("root:x:" in str(m.get("content")) for m in tool_messages)
            print("PASS: minimal tool schema; native file tool cannot read host files")
            start=len(REQUESTS)
            await run(scope_key("web","1","123","avatar-url"),"AVATAR_URL_CASE",remember=False)
            tool_messages=[m for r in REQUESTS[start:] for m in r["messages"] if m.get("role")=="tool"]
            assert any("member_avatar" in str(m.get("content")) and "not a URL" in str(m.get("content")) for m in tool_messages), (tool_messages, REQUESTS[start:])
            print("PASS: avatar URL misuse tells the model to fetch an authorized local path")
            raw=BytesIO()
            Image.new("RGB",(1170,2532),(32,96,184)).save(raw,format="JPEG")
            archived=root/"archived.png"
            archived.write_bytes(raw.getvalue())
            image_views=[]
            image_result=readable_image_view({"full_path":str(archived),"full_status":"available","mime":None},root/"image-views",image_views)
            assert image_result["full_path"].endswith(".jpg") and Path(image_result["full_path"]).read_bytes()==raw.getvalue()
            assert archived.read_bytes()==raw.getvalue(), "archive must retain original bytes and filename"
            global IMAGE_VIEW_PATH
            IMAGE_VIEW_PATH=image_result["full_path"]
            image_turn=await run(scope_key("web","1","123","image-view"),"IMAGE_VIEW_CASE",remember=False,read_paths=[IMAGE_VIEW_PATH],vision=True)
            image_results=[block for event in image_turn.get("tools",[]) if event.get("type")=="tool/result"
                           for block in event.get("data",{}).get("message",{}).get("content",[])
                           if block.get("type")=="tool-result"]
            assert image_results and all(not block.get("isError") for block in image_results),image_results
            assert any("<type>image</type>" in str(block.get("content")) for block in image_results),image_results
            for view in image_views:view.unlink()
            print("PASS: mislabeled JPEG archive remains intact; format-correct view is readable by native DSH image tool")
            start=len(REQUESTS)
            result=await run(scope_key("web","1","123","source"),"SOURCE_READ_CASE",remember=False)
            tool_messages=[m for r in REQUESTS[start:] for m in r["messages"] if m.get("role")=="tool"]
            assert any("random.choices" in str(m.get("content")) for m in tool_messages)
            assert any("calc_roll_point" in str(m.get("content")) for m in tool_messages)
            print("PASS: native read opens current source index and authorized business code without new tools")
            start=len(REQUESTS)
            async def guard(_):return "SAFE_FINAL"
            result=await run(scope_key("qq","2","123"),"GUARD_CASE",guard=guard)
            assert result["messages"][0]["content"]=="SAFE_FINAL"
            assert "RAW_DRAFT" not in json.dumps(result,ensure_ascii=False)
            print("PASS: output guard acts before durable answer")
            result=await run_dsh(scope=group,text="COMPACT_CASE",context="旁听记录："+"合成聊天资料。"*6000,
                model="fixture",endpoint=f"http://127.0.0.1:{server.server_port}",api_key="fixture",
                dispatch=deny,state_root=root,remember=False,compact=True,diagnostics=lambda v:print(v[-1500:]))
            assert result["compacted"],"No durable compaction was performed"
            result=await run(group,"AFTER_COMPACT",remember=False)
            assert result["resumed"]
            print("PASS: DSH compacts a long session and resumes its durable replacement")

    finally:
        server.shutdown();server.server_close()


if __name__=="__main__":asyncio.run(main())
