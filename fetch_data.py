import json, urllib.request, time
ASSETS=["NVO","LLY","ONDS","KTOS","AVAV","CIEN","COHR","LITE","NVT","MOD","VRT","POWL","ETN","GEV","ES=F","NQ=F","YM=F","GC=F","CL=F","NRG","SPY","QQQ","DIA","^VIX","NVDA","AAPL","MSFT","TSLA","AMZN","META","AMD","ASML","FNMA","BYDDY","BBBXF","SHERF","CLNV","DPLS","CYDY","NWBO","AAWH","ENZC","BTC-USD","ETH-USD","SOL-USD","XRP-USD","GC=F","SI=F","CL=F","NG=F","TLT","IEF","HYG","^TNX","EURUSD=X","USDJPY=X","GBPUSD=X","USDILS=X","LUMI.TA","POLI.TA","TEVA.TA","ESLT.TA"]
out={}
for sym in ASSETS:
    url=f"https://query1.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(sym)}?range=6mo&interval=1d&includePrePost=true"
    try:
        req=urllib.request.Request(url,headers={"User-Agent":"Mozilla/5.0"})
        j=json.load(urllib.request.urlopen(req,timeout=20))
        r=j["chart"]["result"][0]; q=r["indicators"]["quote"][0]; m=r["meta"]
        idx=[i for i,v in enumerate(q["close"]) if v is not None]
        out[sym]={"price":m.get("regularMarketPrice"),"prev":([q["close"][i] for i in idx][-2] if len(idx)>1 else m.get("previousClose")),"time":(m.get("regularMarketTime") or 0)*1000,"cur":m.get("currency",""),
        "c":[q["close"][i] for i in idx],"h":[q["high"][i] for i in idx],"l":[q["low"][i] for i in idx],"v":[q["volume"][i] for i in idx]}
    except Exception as e:
        print(sym,e)
    time.sleep(0.3)
json.dump({"updated":int(time.time()*1000),"data":out},open("data.json","w"))
print(len(out))
