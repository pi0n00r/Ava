# Fleet MCP servers

AVA can connect directly to fleet Streamable HTTP MCP servers. Authentication
headers retain their environment references until the MCP client resolves them
for each operation. Credentials must remain in the protected
deployment environment, never in YAML, logs, source, or Admin UI receipts.

```yaml
mcp:
  enabled: true
  servers:
    files:
      transport: streamable-http
      url: https://files.example.invalid/mcp
      headers:
        Authorization: "Bearer ${FILES_MCP_TOKEN}"
      defaults: {timeout_ms: 15000}
    messaging:
      transport: streamable-http
      url: https://messaging.example.invalid/mcp
      headers:
        Authorization: "Bearer ${MESSAGING_MCP_TOKEN}"
      defaults: {timeout_ms: 15000}
    notes:
      transport: streamable-http
      url: https://notes.example.invalid/mcp
      headers:
        Authorization: "Bearer ${NOTES_MCP_TOKEN}"
      defaults: {timeout_ms: 15000}
    automation:
      transport: streamable-http
      url: https://automation.example.invalid/mcp
      headers:
        Authorization: "Bearer ${AUTOMATION_MCP_TOKEN}"
      defaults: {timeout_ms: 15000}
```

The SDK-backed HTTP client negotiates the current MCP protocol, accepts JSON and
SSE responses, and owns a fresh session per operation. It rejects an SSE reply
whose JSON-RPC ID does not match the request and does not replay an
unknown-result tool call. Discovery/setup failures before `tools/call` are
reported as not invoked, not unknown. The existing `streamable-http` configuration spelling
remains supported alongside `streamable_http`. URLs reject embedded credentials
and query data; configured headers are not reported, and redirects are refused.
The protected YAML loader preserves header templates while expanding other
configuration fields. Every configured custom header must be an entire
environment reference; Authorization may prefix that reference with an HTTP
scheme. Literal headers and defaults such as `${TOKEN:-literal}` are rejected,
including through the manager path. SDK
message/session logs are suppressed; AVA retains only metadata-only failure
diagnostics.

MCP tools remain in-call tools. Global discovery does not expose a tool to a
caller: select provider-safe `mcp_<server>_<tool>` names explicitly on the
intended Agent. Assign each tool only after catalog review and synthetic
validation for that Agent's caller-facing role.

### Optional MCP error detail

Set `share_error_text: true` on an individual server only when its returned
error text is suitable for the model and caller context:

```yaml
mcp:
  servers:
    files:
      transport: streamable-http
      url: https://example.invalid/mcp
      share_error_text: true
```

When enabled, AVA appends a whitespace-normalized, 300-character maximum copy
of the server's `isError` text to the generic tool failure message. This lets
the model act on instructions such as requesting a missing field instead of
blindly retrying. The option is off by default and does not expose masked raw
exceptions. It is not a privacy boundary: MCP result content must already be
appropriate for the selected Agent.

For provider-neutral appointment booking through a self-hosted calendar, see
[Appointment booking providers](Appointment-booking-providers.md). The MCP
route is the first-class extension boundary; Ava does not require Calendly or
another hosted scheduling vendor.

## Production acceptance

1. Validate protected environment and YAML without printing values.
2. Prove every configured server returns a non-empty catalog from `ai_engine`.
3. Confirm `/mcp/status` contains no headers or tokens.
4. Confirm unrelated Agent tool assignments are byte/semantic unchanged.
5. Restart only `ai_engine` at zero active calls.
6. Read back source hashes, status, catalogs, and Agent assignments.
