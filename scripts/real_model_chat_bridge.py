"""Translate Codex's text and function calls for the local Chat Completions lane."""

import json


def text_content(content):
    if isinstance(content, str):
        return content
    return "\n".join(part["text"] for part in content)


def wire_name(name, namespace):
    return f"{namespace}__{name}" if namespace else name


def chat_request(request):
    messages = []
    if instructions := request.get("instructions"):
        messages.append({"role": "system", "content": instructions})
    for item in request["input"]:
        kind = item.get("type", "message")
        if kind == "message":
            role = "system" if item["role"] == "developer" else item["role"]
            messages.append({"role": role, "content": text_content(item["content"])})
        elif kind in ("function_call", "custom_tool_call"):
            if not messages or messages[-1]["role"] != "assistant":
                messages.append({"role": "assistant", "content": None})
            arguments = item["arguments"] if kind == "function_call" else json.dumps({"input": item["input"]})
            messages[-1].setdefault("tool_calls", []).append({
                "id": item["call_id"], "type": "function",
                "function": {"name": wire_name(item["name"], item.get("namespace")), "arguments": arguments},
            })
        elif kind in ("function_call_output", "custom_tool_call_output"):
            messages.append({"role": "tool", "tool_call_id": item["call_id"],
                             "content": text_content(item["output"])})
        elif kind != "reasoning":
            raise ValueError(f"Unsupported Responses input item: {kind}")

    tools = []
    tool_names = {}

    def add_tool(tool, namespace=None):
        if tool["type"] == "namespace":
            for member in tool["tools"]:
                add_tool(member, tool["name"])
            return
        name = wire_name(tool["name"], namespace)
        if tool["type"] == "function":
            fields = {key: tool[key] for key in ("name", "description", "parameters") if key in tool}
        elif tool["type"] == "custom":
            fields = {"name": tool["name"], "description": tool["description"],
                      "parameters": {"type": "object", "required": ["input"],
                                     "properties": {"input": {"type": "string"}}}}
        else:
            raise ValueError(f"Unsupported Responses tool: {tool['type']}")
        tool_names[name] = (tool["type"], tool["name"], namespace)
        tools.append({"type": "function", "function": {**fields, "name": name}})

    for tool in request.get("tools", []):
        add_tool(tool)

    chat = {"model": request["model"], "messages": messages, "stream": True}
    if tools:
        chat["tools"] = tools
        choice = request.get("tool_choice", "auto")
        chat["tool_choice"] = {"type": "function", "function": {"name": choice["name"]}} if isinstance(choice, dict) else choice
    return chat, tool_names


def response_events(turn, response_id, tool_names):
    """Emit Responses events for a completed Chat stream."""
    response = {"id": response_id, "status": "in_progress", "output": []}
    yield "response.created", {"response": response}
    if error := turn.get("provider_error"):
        if isinstance(error, str):
            error = {"message": error}
        yield "response.failed", {"response": {**response, "status": "failed", "error": error}}
        return
    finish = turn.get("finish")
    if finish is None:
        return
    incomplete = {"length": "max_output_tokens", "content_filter": "content_filter"}.get(finish)

    output = []
    if text := turn.get("text"):
        item_id = f"{response_id}_msg"
        item = {"id": item_id, "type": "message", "role": "assistant", "status": "in_progress", "content": []}
        yield "response.output_item.added", {"output_index": 0, "item": item}
        yield "response.output_text.delta", {"output_index": 0, "item_id": item_id, "content_index": 0, "delta": text}
        output.append({**item, "status": "completed", "content": [
            {"type": "output_text", "text": text, "annotations": []},
        ]})
        yield "response.output_item.done", {"output_index": 0, "item": output[-1]}
    calls = () if incomplete else turn.get("tool_calls", {}).values()
    for call in calls:
        index = len(output)
        item = {"type": "function_call", "id": f"{response_id}_fn_{index}", "call_id": call["id"],
                "name": call["name"], "arguments": call["arguments"], "status": "completed"}
        kind, name, namespace = tool_names.get(call["name"], ("function", call["name"], None))
        item["name"] = name
        if namespace:
            item["namespace"] = namespace
        if kind == "custom":
            item["type"] = "custom_tool_call"
            arguments = item.pop("arguments")
            try:
                item["input"] = json.loads(arguments)["input"]
            except (ValueError, KeyError, TypeError):
                yield "response.failed", {"response": {**response, "status": "failed",
                                                       "error": {"message": "Invalid custom tool input"}}}
                return
        output.append(item)
        yield "response.output_item.done", {"output_index": index, "item": item}

    response = {**response, "status": "completed", "output": output}
    if (usage := turn.get("usage")) and None not in usage.values():
        response["usage"] = {"input_tokens": usage["input"], "output_tokens": usage["output"],
                             "total_tokens": usage["input"] + usage["output"]}
    if incomplete:
        response.update(status="incomplete", incomplete_details={"reason": incomplete})
        yield "response.incomplete", {"response": response}
    else:
        yield "response.completed", {"response": response}
