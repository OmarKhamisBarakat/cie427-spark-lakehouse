# downloads the csv (~360 MB) if it's not there
import urllib.request
from pathlib import Path
from common import CFG, RAW
if Path(RAW).exists():
    print("already present:", RAW)
else:
    Path(RAW).parent.mkdir(parents=True, exist_ok=True)
    urllib.request.urlretrieve(CFG["download_url"], RAW); print("saved", RAW)
