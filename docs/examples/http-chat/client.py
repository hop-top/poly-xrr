"""A chat client that knows nothing about xrr: base URL from the environment."""
import json
import os
import urllib.request

base = os.environ["OPENAI_BASE_URL"]


def chat(messages):
    req = urllib.request.Request(
        base + "/v1/chat/completions",
        data=json.dumps({"model": "m", "request_id": os.urandom(4).hex(),
                         "messages": messages}).encode(),
        headers={"Content-Type": "application/json",
                 "Authorization": "Bearer " + os.environ.get("OPENAI_API_KEY", "none")})
    with urllib.request.urlopen(req) as r:
        return json.load(r)["choices"][0]["message"]


msgs = [{"role": "user", "content": "CASE-7: what is the answer?"}]
first = chat(msgs)
msgs += [first, {"role": "tool", "tool_call_id": "c1", "content": "42"}]
print(chat(msgs)["content"])
