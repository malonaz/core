---
title: 'ai: speech usage (pricing, SpeechUsageRecord, ownership of speech calls)'
description: 'How speech-to-text and text-to-speech calls are priced, owned, stored and reported: SttModelPricing and TtsModelPricing in the model catalogue (list prices, unpriced models), the SpeechUsageRecord written in the background when a call or stream ends, the optional `parent` with session fallback and why the handler checks it rather than the interceptor, how streams are metered on normal end, cancel and provider error, StatsSnapshot.speech, the Prometheus counters, and what is left out (spend limits).'
labels:
    repo: core
    tags: ai,speech,stt,tts,pricing,usage,stats
    topic: ai
---

Every speech call (`SpeechToText`, `SpeechToTextStream`, `TextToSpeech`, `TextToSpeechStream`,
`StreamTextToSpeech`) leaves a `malonaz.ai.v1.SpeechUsageRecord`
(`organizations/{organization}/users/{user}/speechUsageRecords/{speech_usage_record}`): speech type, model,
model usage, price, labels. Never audio nor text. Code: `go/ai/ai_service/speech.go`, called by
`runtime.go`; tests in `speech_test.go` and `go/test/ai/ai_service/sat/speech_test.go`.

## Pricing

- In the catalogue (`go/ai/ai_service/provider/configs/*.json`), in the units providers publish: dollars per
  minute of audio (`SttModelPricing`), per million characters (`TtsModelPricing`). They are the pay-as-you-go
  list prices: a negotiated rate is changed there, and stored prices never move.
- A model without `pricing` is recorded at price 0, its quantities intact. Unpriced as of 2026-12:
  cartesia `sonic-3`, xai `stt-streaming`, groq `whisper-large-v3` and `-turbo`, openai `gpt-transcribe`.
- Deepgram, https://deepgram.com/pricing: the table shows the streaming rates; the pre-recorded ones are in the page's
  JSON-LD (`"Nova-3 Monolingual (Pre-recorded)"`). Speaker diarization is **included** on pre-recorded audio and an add-on
  on streaming only (the add-on's tooltip); keyterms are an add-on on both. `language_code: "multi"` is billed at the multilingual rate.
- Quantities are whole seconds (`ResourceConsumption.quantity` is an int64), rounded per call.

## Who pays

- `parent` on the request, or on a stream's configuration, names the user. Empty: the session's principal
  when it is a user. Neither: the call works, Prometheus counts it, a warning is logged, nothing is stored.
- The interceptor cannot read a bidi stream's messages, and hosts grant speech methods without a condition, so
  `speechOwner` checks the parent of all five: a call presented by a service account
  (`authentication.PresentedByServiceAccount`: `session.caller`, or the principal itself) may name any user, as for
  `CreateDecision`; anyone else only themselves (`PermissionDenied`). A server without authentication checks nothing.
- So a gateway that proxies a speech method would present its caller's parent as its own: it must
  check the parent first, as gateways do for every `parent`.

## Metering

- Recorded once, when the provider returns: normal end, client cancel or provider error alike. A stream
  that sent no audio (or, for text to speech, produced none) leaves nothing.
- Speech to text: PCM bytes over the declared format, counted once the provider asks for the next message, that is
  once it has sent the chunk on. Client-declared durations are never used. The usage is then sent as the stream's last
  message, on a normal end only.
- Text to speech: what the provider reports (Deepgram's billable count); when it could not report, all the
  characters it was sent, once it has produced audio.
- `TextToSpeech` runs over `TextToSpeechStream`, which does the recording.
- The write runs in the background on a detached context (5s) and is awaited at shutdown: a
  failing or slow database never reaches the caller. A failure logs an error with the price and counts in
  `ai_speech_usage_record_failures_total`. Tests reading a record back must poll.

## Reporting

- `ComputeStats`: `StatsSnapshot.speech`, from `computeModelStats` over `speech_usage_record`.
- Prometheus: `ai_model_seconds_total{direction}`, `ai_model_characters_total`, `ai_model_speech_cost_dollars_total{unit}`.
  The token counters are untouched; `ai_model_requests_total` now counts streams too.
- Speech does not count towards the agent service's spend limits (`spend_limit.go` sums messages and decisions).
