---
title: 'ai: generations repeating a tool call'
description: 'Models (gemini-4-hydrogen, 2026-11) can degenerate into emitting the same tool call over and over in one generation; ai_service ends the generation at the third identical call (same name, same arguments) and keeps it, not failed. How it stops the provider, what is persisted, what was seen in production.'
labels:
    repo: core
    tags: ai,gemini,tool-calls,discovery,generation
    topic: ai
---

## The failure

One generation emitting the same call until something stops it. Seen on gemini-4-hydrogen at low
effort in kenji's Harper (2026-11-25 to 12-01): 6 generations, all `ProjectGateway_Discover` with
`{"tools": []}` or the name of an already discovered write method, 107 to 1,468 calls each, at the
step where the model meant to call a discovered (so provider-undeclared) tool. Never seen on
gemini-3.8-flash. Before the guard the provider streamed until the client's deadline (kenji: 120 s),
the generation failed as `context canceled`, and its usage was never recorded.

## The guard

`generateMessageWrapper.Send` (`go/ai/ai_service/generate_message.go`) counts each completed call's
identical predecessors (`proto.Equal` on the arguments): at `maxIdenticalToolCalls` (2) the next one
returns `errToolCallLoop`. That error stops the async sender, every provider stops reading once
`sender.Err()` is set, and `StreamGenerateMessage` keeps the generation as accumulated: the repeat is
never forwarded or stored, partial blocks are dropped, the stop reason is TOOL_CALL, usage is what
arrived. The client answers the kept calls as usual and the next generation usually moves on.
Generations that never reach the cap are untouched: one stutter (two identical calls) still goes
through as generated.

Spotting it in a chat's messages: a `ProjectGateway_Discover` (or any call) repeated within one
assistant message, `WARN ended a generation repeating a tool call` in the logs.
