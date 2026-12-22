"""Private, read-only connection check. No command to register keys or place orders."""
import asyncio, json, os, sys, contextlib, stat
from pathlib import Path
import certifi
os.environ["SSL_CERT_FILE"] = certifi.where()
from fund_config import credentials
from sparkling_terms import TermsError
try:
    from sparkling_lighter import connect
except TermsError:
    connect = None
from watch import watch

async def run(path):
    if not path:
        await watch(1)
        return 'public'
    if connect is None: return "terms"
    file=Path(path)
    try:
        info=file.lstat()
        if not file.is_absolute() or not stat.S_ISREG(info.st_mode) or info.st_size>16384:
            return 'invalid'
        if info.st_uid!=os.getuid() or info.st_mode & 0o077:
            return 'permissions'
        idx,slot,key=credentials(file)
        if idx<0 or slot<0 or not key or len(key)<32:
            return 'invalid'
        del key
    except (OSError,ValueError,TypeError,KeyError):
        return 'invalid'
    client=None
    try:
        client=await connect(env_file=file)
        if client.unresolved: return 'pending'
        client.stream.require()
        if client.account_index!=idx: return 'invalid'
        if not client.trading_ready: return 'unverified'
        return 'verified '+str(idx)
    finally:
        if client: await client.close()

def main():
    os.umask(0o077)
    try:
        req=json.loads(sys.stdin.buffer.readline(16384))
        if set(req)=={'mode'} and req['mode']=='public':
            path=None
        elif set(req)=={'path'} and isinstance(req['path'],str) and req['path']:
            path=req['path']
        else: return 'invalid'
        return asyncio.run(asyncio.wait_for(run(path),timeout=85))
    except BlockingIOError: return 'busy'
    except (asyncio.TimeoutError, TimeoutError, ConnectionError): return 'timeout'
    except Exception: return 'unverified'
if __name__=='__main__':
    with contextlib.redirect_stdout(sys.stderr):
        result=main()
    print(result,flush=True)
