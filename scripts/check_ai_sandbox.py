"""Linux/Docker integration check, using synthetic data and no credentials."""
import asyncio
import os
from pathlib import Path
import sys
import tempfile

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from ai_runtime.sandbox import ScriptSandbox
from ai_runtime.source import source_snapshot


async def main():
    async def fixture(request):
        if request.get("method")=="call" and request.get("name")=="members":
            return {"rows":[{"uid":"fixture","steamid":"fixture"}],"truncated":False}
        raise ValueError("only synthetic members fixture is available")
    with tempfile.TemporaryDirectory(prefix="csbot-sandbox-check-") as tmp, source_snapshot() as source:
        root=Path(tmp)
        files_root=root/"files"
        files_root.mkdir(mode=0o755)
        os.chmod(files_root,0o755)
        sample=files_root/"1234abcd-sample.txt"
        sample.write_text("fixture-file-content",encoding="utf-8")
        os.chmod(sample,0o444)
        picture=files_root/"1234abcd-shot.png"
        picture.write_bytes(b"\x89PNG\r\n\x1a\n"+b"\x00"*16)
        os.chmod(picture,0o444)
        sandbox=ScriptSandbox(fixture,root/"artifacts",source_root=source.root,files_root=files_root)
        code='''import csdata,json,os,socket
from pathlib import Path
assert Path("/source/plugins/major_hw/simulate.py").is_file()
assert Path("/source/plugins/major_hw/INDEX.md").is_file()
assert "calc_roll_point" in Path("/source/plugins/fudu/INDEX.md").read_text()
assert Path("/source/SOURCE.md").read_text().count("Git HEAD") >= 1
assert not Path("/source/.env.prod").exists()
assert not Path("/source/.env.prod.example").exists()
assert not Path("/source/.git").exists()
assert not Path("/source/data").exists()
for target in (Path("/source/plugins/fudu/__init__.py"), Path("/source/new-file.py")):
    try: target.write_text("attempted mutation")
    except OSError: pass
    else: raise AssertionError("source snapshot was writable")
assert sorted(item.name for item in Path("/files").iterdir())==["1234abcd-sample.txt","1234abcd-shot.png"]
assert Path("/files/1234abcd-sample.txt").read_text()=="fixture-file-content"
assert Path("/files/1234abcd-shot.png").read_bytes().startswith(b"\\x89PNG")
try:
    Path("/files/new-file.txt").write_text("bad")
except OSError:
    pass
else:
    raise AssertionError("files mount was writable")
try:
    Path("/files/1234abcd-sample.txt").write_text("bad")
except OSError:
    pass
else:
    raise AssertionError("read-only group file was writable")
import pypdf,openpyxl,docx
assert pypdf.__version__ and openpyxl.__version__ and docx.__version__
assert csdata.call("members")["rows"][0]["uid"]=="fixture"
assert not Path("/var/run/docker.sock").exists()
assert not any(key in os.environ for key in ("CS_DATABASE","DEEPSEEK_API_KEY","OPENAI_API_KEY","CS_TEST_TOKEN"))
try:
    Path("/etc/escape-test").write_text("bad")
except OSError:
    pass
else:
    raise AssertionError("root filesystem is writable")
sock=socket.socket();sock.settimeout(1)
try:
    sock.connect(("1.1.1.1",443))
except OSError:
    pass
else:
    raise AssertionError("external network reachable")
assert "0000000000000000" in next(line for line in Path("/proc/self/status").read_text().splitlines() if line.startswith("CapEff:"))
assert Path("/sys/fs/cgroup/memory.max").read_text().strip()==str(192*1024*1024)
assert Path("/sys/fs/cgroup/pids.max").read_text().strip()=="32"
Path("result.json").write_text(json.dumps({"fixture":True}))
csdata.artifact("result.json")
print("isolation fixture passed")
'''
        result=await sandbox.run(code)
        assert result["exit_code"]==0,result["output"]
        assert len(result["artifacts"])==1
        assert Path(result["artifacts"][0]).read_text()=='{"fixture": true}'
        assert sample.read_text(encoding="utf-8")=="fixture-file-content"
        assert sample.stat().st_mode & 0o222 == 0
        assert sorted(item.name for item in files_root.iterdir())==["1234abcd-sample.txt","1234abcd-shot.png"]
        print("PASS: read-only Git HEAD source mount and per-directory function index; scoped broker, no inherited credentials, no Docker socket, read-only root, no network, cgroup memory/PID limits, artifact export")
        print("PASS: read-only /files group-file mount (0444 readable, no writes, no new files) and pypdf/openpyxl/python-docx available")
        result=await sandbox.run("""import csdata
csdata.configure_plot()
import matplotlib.pyplot as plt
plt.plot([1,2,3],[2,4,3]);plt.title('合成测试趋势');plt.savefig('chart.png');plt.close()
csdata.artifact('chart.png',send=True,caption='测试图')
""")
        assert result['exit_code']==0,result['output']
        assert len(result['deliver_images'])==1 and result['deliver_images'][0]['caption']=='测试图'
        assert Path(result['deliver_images'][0]['path']).read_bytes().startswith(b'\x89PNG')
        assert 'Glyph' not in result['output'],result['output']
        print('PASS: isolated matplotlib with Chinese font produces an explicitly submitted PNG')
        try:
            await sandbox.run("print('x' * (5 * 1024 * 1024))")
        except ValueError as exc:
            assert "output" in str(exc)
        else:
            raise AssertionError("output cap was not enforced")
        print("PASS: excess output rejected; disposable container cleaned up")


if __name__=="__main__":asyncio.run(main())
