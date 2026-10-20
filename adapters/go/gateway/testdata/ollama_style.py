"""An Ollama-API client of the gateway window.

It sends what the ollama Python and JavaScript libraries send with their host
set to the window: JSON bodies with no key, a streamed /api/chat read as
newline-delimited JSON until done, a non-streamed tool round in which the
assistant turn is sent back as the library echoes it (tool calls without an
id, arguments as an object) and the tool's answer names the tool, and the
list, show, ps, version, generate, embed and pull calls.

    ollama_style.py <base URL> <model>

Prints one JSON line with what each call returned. Exits 3 with the status and
body on any answer but 200, except the pull, whose answer it reports.
"""
import http.client
import json
import sys
import urllib.parse

if len(sys.argv) != 3:
    print(__doc__)
    raise SystemExit(2)
base, model = sys.argv[1:]
url = urllib.parse.urlsplit(base)
HEADERS = {"Content-Type": "application/json", "Accept": "application/json", "User-Agent": "ollama-python/0.6.0"}


def call(method, path, body=None, expect=200):
    conn = http.client.HTTPConnection(url.hostname, url.port, timeout=30)
    conn.request(method, path, None if body is None else json.dumps(body), HEADERS)
    resp = conn.getresponse()
    raw = resp.read()
    if resp.status != expect:
        print(json.dumps({"path": path, "status": resp.status, "body": raw.decode("utf-8", "replace")}))
        raise SystemExit(3)
    return resp, raw


def stream(path, body):
    conn = http.client.HTTPConnection(url.hostname, url.port, timeout=30)
    conn.request("POST", path, json.dumps(body), HEADERS)
    resp = conn.getresponse()
    if resp.status != 200:
        print(json.dumps({"path": path, "status": resp.status, "body": resp.read().decode("utf-8", "replace")}))
        raise SystemExit(3)
    parts = []
    for line in resp:
        if not line.strip():
            continue
        part = json.loads(line)
        if "error" in part:
            print(json.dumps({"path": path, "error": part["error"]}))
            raise SystemExit(4)
        parts.append(part)
        if part.get("done"):
            break
    return resp.getheader("Content-Type"), parts


out = {}
out["version"] = json.loads(call("GET", "/api/version")[1])["version"]
tags = json.loads(call("GET", "/api/tags")[1])["models"]
out["tags"] = [m["name"] for m in tags]
show = json.loads(call("POST", "/api/show", {"model": model})[1])
out["capabilities"] = show["capabilities"]
out["ps"] = [m["name"] for m in json.loads(call("GET", "/api/ps")[1])["models"]]

kind, parts = stream("/api/chat", {"model": model, "messages": [{"role": "user", "content": "hi"}],
                                   "options": {"temperature": 0.2, "num_ctx": 2048}, "keep_alive": "5m"})
out["chat_content_type"] = kind
out["chat_text"] = "".join(p["message"]["content"] for p in parts)
out["chat_done"] = {k: parts[-1].get(k) for k in ("done", "done_reason", "eval_count", "prompt_eval_count", "model")}

tools = [{"type": "function", "function": {"name": "replace_lines", "description": "Replace lines of a file",
                                           "parameters": {"type": "object", "properties": {"path": {"type": "string"}}}}}]
messages = [{"role": "user", "content": "edit a.py"}]
first = json.loads(call("POST", "/api/chat", {"model": model, "messages": messages, "tools": tools, "stream": False})[1])
calls = first["message"].get("tool_calls", [])
out["tool_calls"] = [{"name": c["function"]["name"], "arguments": c["function"]["arguments"]} for c in calls]
messages.append({"role": "assistant", "content": first["message"]["content"],
                 "tool_calls": [{"function": {"name": c["function"]["name"], "arguments": c["function"]["arguments"]}} for c in calls]})
messages.append({"role": "tool", "content": "replaced", "tool_name": "replace_lines"})
second = json.loads(call("POST", "/api/chat", {"model": model, "messages": messages, "tools": tools, "stream": False})[1])
out["after_tool"] = second["message"]["content"]

generated = json.loads(call("POST", "/api/generate", {"model": model, "prompt": "hi", "stream": False})[1])
out["generate"] = {"response": generated["response"], "done": generated["done"], "done_reason": generated["done_reason"]}
loaded = json.loads(call("POST", "/api/generate", {"model": model})[1])
out["load"] = loaded["done_reason"]

embedded = json.loads(call("POST", "/api/embed", {"model": model, "input": ["a", "b"]})[1])
out["embeddings"] = embedded["embeddings"]

conn = http.client.HTTPConnection(url.hostname, url.port, timeout=30)
conn.request("POST", "/api/pull", json.dumps({"model": "llama3.2", "stream": False}), HEADERS)
pull = conn.getresponse()
out["pull"] = {"status": pull.status, "error": json.loads(pull.read())["error"]}
print(json.dumps(out))
