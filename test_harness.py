# test_harness.py
import asyncio
import httpx
import time

PROXY = "http://127.0.0.1:8000/proxy/score"

async def fire(n=20):
    async with httpx.AsyncClient(timeout=30) as c:
        tasks = []
        t0 = time.time()
        for i in range(n):
            # small delay between starts to concentrate in ~1s
            tasks.append(c.get(PROXY, params={"q":f"test{i}","priority":1}))
        resp = await asyncio.gather(*tasks, return_exceptions=True)
        t1 = time.time()
        successes = sum(1 for r in resp if isinstance(r, httpx.Response) and r.status_code < 500)
        print(f"Sent {n} requests in {t1-t0:.2f}s -> successes {successes}")
        for r in resp[:10]:
            print(type(r), getattr(r, "status_code", None))

if __name__ == "__main__":
    asyncio.run(fire(20))
