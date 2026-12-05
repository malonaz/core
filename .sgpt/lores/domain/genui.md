---
title: 'genui: generative-UI protocol'
description: 'genui: generative-UI protocol — proto components (malonaz.ai.genui.v1) exposed as AI tools, streamed as tool calls and rendered by client surfaces.'
labels:
    repo: core
    topic: genui
---

genui is the generative-UI protocol shared by agentic chat surfaces. How it works: each genui component is a proto message (malonaz.ai.genui.v1) exposed to the model as its own AI tool via AiEngine.CreateTool (an agent granted the whole `toolSets/genui` set discovers them through `Genui_Discover`; one granted alone is declared eagerly), which stamps the ai-engine.malonaz.com/proto-message annotation on the tool and, by inheritance, on every tool call. The server streams tool calls verbatim (including partials, so components render progressively); clients identify a genui tool call from that annotation and parse its arguments into the typed component.

Display components (KeyValueList, Timeline, Chart, Table, ResourceCard, ResourceList, Stat, ActionRow, ResourceTree, DiffCard) are rendered and acknowledged with 'ok'; input components (Choice, MultiChoice, Confirmation, Form, ResourcePicker, Slider, DateTimePicker, DiffReview) end the agentic turn — the user's answer round-trips as a tool_result carrying the canonical JSON of malonaz.ai.genui.v1.InputResponse.

Resource components carry only resource names; renderers hydrate display data from the client's stores. Adding a component means: a proto message, a tool registration in each surface's toolkit config, and a renderer per app.

## Key files (under ~/core)
- malonaz/ai/genui/v1/...
- malonaz/ai/genui/v1/BUILD
- malonaz/ai/v1/message.proto
- malonaz/ai/v1/tool.proto
