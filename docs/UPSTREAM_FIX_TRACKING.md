# Upstream fix tracking

This maintained 7.x line reviews upstream changes for corrections to existing functionality. It does not import a new provider or the 8.x migration merely because upstream changed its major version.

Selected-fix integration checkpoint: upstream **v8.0.3**, `feeda17af4f0a6fd83299c650e1a45323985e051` (2026-12-22). Ava v7.9.0 integrates the selected corrections below. This is a selective 7.x integration, not an ancestry merge or a claim that every upstream change is included. Older partial/pending items remain explicit. Later upstream commits require a new review.

## v8.0.3 checkpoint selections

| Upstream change | Disposition in v7.9.0 |
| --- | --- |
| #1053 `5e4ad7cf` | Adapted external-containerd procfs socket-table fallback: one bounded read-only nonrecursive retry, preserving identity verification and the fork's stdin source bootstrap. Prepare-for-8 mount ordering is excluded with that unselected migration. |
| #1054 `b5682f80` | Adapted interrupted playback-drain cancellation: stream cancellation returns false; cancellation of the waiting call task still propagates. Full 8.x continuation/watchdog ownership rewrite remains pending. Credit: Oliver Maller and Haider Jarral. |
| #1055 `368cb864` | Deferred 8.x selected-pipeline readiness/UI architecture; no equivalent implementation or acceptance claimed. |
| #1056 `d893b4d4` | Optional CPU recovery excluded; GPU behaviour is unchanged and no CPU fallback is enabled. |
| #1057 `3d2ebe5b` | Google Auth floor already selected. FastAPI/OpenTelemetry dependency-set migration remains unselected pending compatibility tests. |
| #1059 `b83e3806` | Frontend dependency-set update deferred; version parity alone is not a functional correction. |
| #1064 `47b09f80` | Tool-argument parsing/rejection already adapted. Model-name request refusals and forced reasoning overrides removed by operator direction; explicit reasoning settings remain intact. No model allowlist added. Context tool policy is not changed by this checkpoint. |
| #1065 `feeda17a` | Buildx and Compose both pin and verify compiled `golang.org/x/net` v0.64.0. Upstream 8.x release metadata excluded. |


Post-checkpoint selections for v7.9.0: [`47b09f80`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/47b09f80) contributes only the OpenAI tool-argument parsing and rejection behavior, not the 8.x pipeline refactor. [`3d2ebe5b`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/3d2ebe5b) contributes only the Admin Google Auth 2.63.5 floor; its unrelated FastAPI and frontend changes remain unselected. Upstream Gemini 4 Live and Gemini Live 1 model updates were already adapted in v7.8.6. Gemini Helium is not yet in upstream Ava's catalog and does not support the Live API; it requires a separate modular-LLM compatibility review rather than insertion into the voice-agent Live picker.

| Upstream | Change | 7.x disposition |
| --- | --- | --- |
| [`b08dab36`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/b08dab36) | release: AVA 8.0.0 (#968) | Excluded: 8.0 release |
| [`40fac36f`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/40fac36f) | ci: re-pin the 8.0 recovery-identity baseline to the published commit (#983) | Excluded: 8.0 CI identity |
| [`7b69d6fe`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/7b69d6fe) | docs(release): record v8.0.0 published facts and box qualification (#982) | Excluded: 8.0 release facts |
| [`d6867975`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/d6867975) | docs: link the AVA 8.0 overview video from README and release notes (#985) | Excluded: 8.0 release media |
| [`b0943a62`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/b0943a62) | docs(release): record the 8.0.0 live-call results per provider pair (#984) | Excluded: 8.0 call qualification notes |
| [`76b3702e`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/76b3702e) | docs(upgrade): document the data/ group refusal in Prepare for 8.0 and the lxcfs preflight limit (#988) | Deferred: 8.0 upgrade documentation |
| [`9b6df563`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/9b6df563) | ci: skip the test, build and image-size jobs for docs-only changes (#989) | Excluded: CI docs-only scheduling |
| [`45d7ab1b`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/45d7ab1b) | fix(upgrade): qualify Agents and settings preparation checks (#990) | Deferred: 8.0 upgrade preparation |
| [`b5e548d1`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/b5e548d1) | test(chat): stabilize action-rejection fixture identifiers (#993) | Excluded: test fixture only |
| [`d2d775f0`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/d2d775f0) | fix(config): declare the local-hybrid language-model provider (#992) | Excluded: new local-hybrid provider |
| [`9b38cebd`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/9b38cebd) | fix(config): declare the CAMB AI pipeline providers (#994) | Excluded: new CAMB providers |
| [`311edd53`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/311edd53) | test(message-save): add contract, capability probe and reference receiver (#998) | Deferred: message-save reference tests |
| [`056bd0dc`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/056bd0dc) | Fix Gnani Evon verification for OpenAI-compatible chat (#1000) | Excluded: new Gnani provider |
| [`f1413c55`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/f1413c55) | fix(tools): accept non-object raw JSON from in-call HTTP tools (#1001) | Adapted: bounded non-object HTTP tool results |
| [`2f821624`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/2f821624) | fix(outbound): harden post-answer safety-net writes with fail-closed verification (#978) | Pending: outbound post-answer safety-net requires separate 7.x adaptation |
| [`dbbea8f6`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/dbbea8f6) | Harden CI skip decisions and verify Linux host detection (#1008) | Deferred: CI and host-detection checks |
| [`b2bbe2f6`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/b2bbe2f6) | Stabilize Admin timing tests and bundle patched DOMPurify for both editors (#1009) | Adapted: patched DOMPurify |
| [`02a6cc4d`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/02a6cc4d) | fix(pipeline): keep call config in tool continuations and handle follow-up results (#1004) (#1006) | Partial: Ollama results adapted; continuation engine remains pending |
| [`cf441b6e`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/cf441b6e) | Replace python-jose and update Admin lint and test dependencies (#1011) | Adapted: PyJWT in Admin |
| [`eb2d0863`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/eb2d0863) | Add an isolated SIP and hybrid call pilot and consolidate main CI (#1013) | Deferred: SIP pilot and CI, no runtime provider addition |
| [`0cbd978b`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/0cbd978b) | Add read-only dependency and release reports and shared provider tests (#1014) | Deferred: reporting and shared-provider tests |
| [`f2800873`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/f2800873) | Keep streaming audio and input gain state with the active conversation (#1015) | Partial: current-call resampler guard; full conversation state rewrite pending |
| [`376a7aff`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/376a7aff) | Align Admin and engine dependencies and keep Monaco workers local (#1016) | Partial: existing client dependency floors; Monaco worker change pending |
| [`571e0f0b`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/571e0f0b) | Update Admin icons to Lucide 1.89 and stabilize the FreePBX drawer focus test (#1017) | Deferred: Admin icon/focus maintenance |
| [`4cfb124a`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/4cfb124a) | Update Local AI inference, speech recognition and resampling dependencies (#1018) | Adapted: Local AI dependency pins and the matching CUDA base |
| [`5aa88892`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/5aa88892) | Wait for SQLite schema discovery during concurrent Agent file imports (#1019) | Pending: concurrent Agent file-import schema check |
| [`97937950`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/97937950) | Fix upgrade preparation on installer layouts and web memory checks under lxcfs (#1020) | Deferred: 8.0 upgrade preparation |
| [`98fdbe18`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/98fdbe18) | Patch six HIGH advisories in AVA runtime images and Docker plugins (#1022) | Adapted: runtime and Docker plugin floors |
| [`e2b4afe2`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/e2b4afe2) | Fix ExternalMedia RTP audio conversion and OpenAI Realtime model rejection (#1023) | Adapted: RTP conversion and OpenAI Realtime rejection |
| [`fa462676`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/fa462676) | Unblock hybrid ringback and correct pipeline file playback (#1024) | Adapted: ringback and pipeline playback |
| [`c9ecf049`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/c9ecf049) | Handle late Grok hangup events and count Local Full caller turns (#1025) | Adapted: Grok hangup and Local Full turns |
| [`f8bd8b84`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/f8bd8b84) | Recreate stopped containers without starting them and document LXC verification (#1026) | Pending: stopped-container upgrade behavior |
| [`48827c51`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/48827c51) | Prepare AVA 8.0.1 and verify upgrade readiness against the selected release (#1021) | Excluded: 8.0.1 release preparation |
| [`72e27279`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/72e27279) | Allow verified backups after restoring remapped Compose volumes (#1039) | Pending: remapped Compose-volume backup behavior |
| [`416a45f9`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/416a45f9) | Migrate native OpenAI summaries and align wizard, CLI and Speech compatibility (#1040) | Adapted: native OpenAI summary, setup and CLI paths |
| [`baa4261b`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/baa4261b) | Preserve verified knowledge vault identity across device changes (#1029) | Pending: knowledge-vault device identity |
| [`3d40da9d`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/3d40da9d) | Keep hidden model markup out of streamed speech and retries (#1038) | Partial: streamed markup filter; retry ownership pending |
| [`4002a1d4`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/4002a1d4) | Support Gemini 4 Live fast mode and finish farewell playback before hangup (#1041) | Adapted: Gemini 4 Live fast mode |
| [`c45467e3`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/c45467e3) | Prepare AVA Core v8.0.2 for release (#1042) | Excluded: 8.0.2 release preparation |
| [`e014bb3d`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/e014bb3d) | Credit v8.0.2 contributors in the README and require a matching release credit check | Excluded: 8.0.2 credits |
| [`54cf93b9`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/54cf93b9) | Correct Vertex Gemini Live retirement and document saved model migrations (#1044) | Adapted: Vertex Gemini Live retirement |
| [`cbab7c3f`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/cbab7c3f) | Keep Admin build identity and CLI results visible when the web updater fails (#1045) | Pending: Admin updater observation and CLI result visibility |
| [`701136f5`](https://github.com/hkjarral/AVA-AI-Voice-Agent-for-Asterisk/commit/701136f5) | Support Gemini Live 1 and Deepgram managed Luna and Terra in Admin and runtime (#1046) | Adapted: Gemini Live 1 and Deepgram managed models |

"Adapted" means the relevant behavior was reworked for this fork. "Partial" and "Pending" identify upstream fixes that still need a separate 7.x design and test. Release notes describe only the selected behavior.

Ava v7.9.1 packages the adapted rows below from the reviewed v8.0.4 delta. Excluded and partial rows remain as recorded.

## v8.0.4 delta review for the 7.x line

Upstream v8.0.3 is `feeda17af4f0a6fd83299c650e1a45323985e051`; v8.0.4 is `76c51693015c976acbc6050071b168e5d742c7eb`. The 7.x fork does not adopt the upstream version number or the 8.x architecture. This review records selected behavior, not a claim of full v8.0.4 equivalence.

| Upstream change | 7.x disposition |
| --- | --- |
| `37d7181d` audio frame/resampler performance | Adapted: guarded per-frame debug formatting and bandlimited resampler equivalence. |
| `183ab115` pipeline status freshness/dependency set | Adapted 7.x live-status freshness: a silent SSE stream now times out after 45 seconds and re-fetches via the existing poll path; frontend stream tests and typecheck pass. The upstream monotonic hub-generation protocol is excluded because 7.x has no matching server timing contract. Its dependency-set changes are excluded from this fix backport. |
| `77750259` service probes and media access | Adapted: validated Admin destinations, pinned requests, shared-media ownership checks, pipeline media guards, and legacy local-media leaf access through a directory descriptor. Existing signed remote-media handling remains in place. |
| `cfda2d84` direct-question hangup guard | Adapted to the 7.x pipeline: direct questions under normal policy cannot trigger an unsupported hangup; existing caller-end markers remain authoritative. |
| `3e06a2e3` ElevenLabs wizard origin | Adapted: agent ID becomes a final segment on the fixed provider origin, with redirects declined. |
| `18f3b8be` Admin labels | MCP disabled-server status is already separate in the 7.x page. Adapted the Faster Whisper menu to retain an unlisted running or pending model; 7.x UI tests and typecheck pass. |
| `0e47a60f` Local AI dependency compatibility | Excluded from this 7.x fix backport: Transformers/Hub/CUDA changes and MeloTTS preparation would replace the GPU base and change model-loading behavior. The current 3.11 GPU overlay stays pinned; a separate image qualification is required if those dependencies are selected later. |
| `e36064de` MCP forms, mixed speak-field blocks, keypad activity, recovery cap | Adapted the no-input recovery cap, MCP form-save stale-setting protection, and mixed JSON/plain-text speech-field extraction. Excluded the upstream pipeline keypad activity hook because the 7.x call path has no corresponding hook; existing transfer DTMF remains a separate behavior and is not claimed fixed by this row. |
| `d5da7c11` patched CSS selector parser | Adapted: the 7.x Admin dependency tree resolved the vulnerable 7.1.6 parser through Tailwind; override and lock now resolve only 7.1.8. Fresh install and frontend build pass. |
| `d95defa8` MCP/messaging dependency versions | Excluded from this fix backport: the commit changes SDK/client version pins and documentation but supplies no independent 7.x behavior fix. Existing 7.x integration pins remain; selecting new versions requires separate client compatibility tests. |
| `5ffc2659` duplicate farewell after a spoken closing | Adapted to 7.x: reuse an already spoken closing only for a successful ordinary hangup when the text matches the closing policy and its file or stream completion is confirmed. An interrupted or non-closing reply retains dedicated farewell playback. The existing continuation path has the same receipt guard; 7.x lifecycle, stream and policy tests pass. No 8.x continuation ownership rewrite was imported. |
| `76c51693` v8.0.4 release metadata | Excluded from the 7.x line. |

Python 3.13+ audio compatibility is a separate change: `audioop-lts==0.3.1` supplies the removed standard-library `audioop` API only on newer Python. Both Python 3.11 and 3.14 passed the same 41 audio codec/resampler tests. The production Dockerfile remains on Python 3.11.
