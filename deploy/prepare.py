from pathlib import Path
import re
p=Path('consumer/consumer.py')
s=p.read_text()
if 'os.environ.get("DB_PASSWORD"' not in s:
    s,n=re.subn(r"(?m)^POSTGRES_PASSWORD = ['\"]secret['\"]$", 'import os\nPOSTGRES_PASSWORD = os.environ.get("DB_PASSWORD", "secret")',s)
    if n!=1: raise SystemExit('Unexpected consumer configuration. Check POSTGRES_PASSWORD before proceeding.')
    compile(s,str(p),'exec')
    p.write_text(s)
