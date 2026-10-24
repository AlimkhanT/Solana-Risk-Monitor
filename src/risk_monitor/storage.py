from pathlib import Path
from datetime import datetime, timezone
import hashlib,json


def save_raw(folder,source,payload,at):
    if not source.replace('_','').isalnum():
        raise ValueError('invalid source')
    digest=hashlib.sha256(payload.encode()).hexdigest()
    day=datetime.fromtimestamp(at,timezone.utc).strftime('%Y-%m-%d')
    rel=f'{day}/{source}.jsonl'
    p=Path(folder)/rel
    p.parent.mkdir(parents=True,exist_ok=True)
    record={'at':at,'sha256':digest,'payload':payload}
    with p.open('ab') as f:
        offset=f.tell()
        f.write((json.dumps(record,ensure_ascii=False)+'\n').encode())
    return f'{rel}#{offset}'


def load_raw(folder,reference):
    rel,offset=reference.rsplit('#',1)
    root=Path(folder).resolve()
    path=(root/rel).resolve()
    if not path.is_relative_to(root):
        raise ValueError('invalid path')
    with path.open('rb') as f:
        f.seek(int(offset))
        record=json.loads(f.readline())
    if hashlib.sha256(record['payload'].encode()).hexdigest()!=record['sha256']:
        raise ValueError('hash mismatch')
    return record
