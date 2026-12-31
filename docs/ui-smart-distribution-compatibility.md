# Smart Distribution UI Compatibility

This document describes the upstream UI changes required for the Smart distribution modes.

## Compatibility Rule

Keep all existing behavior unchanged unless the UI receives a new Smart distribution field.

Fallback values:

```text
distribution: sticky
candidateCount: 3
```

If a field is missing or unsupported:

- Continue using the existing Smart node selection behavior.
- Do not enable weighted distribution automatically.
- Do not treat an omitted candidate count as a configuration error.
- Do not change existing fixed-node operations.

## New Global Configuration

```yaml
smart-distribution: sticky
smart-candidate-count: 3
```

Supported `smart-distribution` values:

- `sticky`
- `weighted-random`
- `weighted-round-robin`

Recommended UI values:

- Default: `sticky`
- Candidate count minimum: `1`
- Candidate count maximum: `10`
- Candidate count default: `3`

### Strict Validation Semantics

- Candidate count must be an integer in the range `1`–`10`.
- Explicit invalid values (`0`, negative, greater than `10`, non-integer or non-numeric) in the global configuration, a Smart group or a rule parameter are rejected during parsing with an error. Values are never silently truncated or replaced by the default.
- Missing fields keep the existing default/inheritance behavior: the global default is `sticky` and `3`; a Smart group inherits global values only when its own field is absent.
- The `distribution` / `candidateCount` values returned by the API and the values used for actual selection are the effective validated values.

## New Smart Proxy Group Configuration

```yaml
proxy-groups:
  - name: SmartProxy
    type: smart
    proxies:
      - node-a
      - node-b
      - node-c
    distribution: weighted-random
    candidate-count: 3
```

Smart proxy group responses add these optional fields:

```json
{
  "distribution": "weighted-random",
  "candidateCount": 3
}
```

These fields are returned by:

- `GET /proxies`
- `GET /proxies/{name}`
- `GET /group`
- `GET /group/{name}`

UI fallback:

```typescript
const distribution = proxy.distribution ?? "sticky"
const candidateCount = proxy.candidateCount ?? 3
```

Show distribution controls only when the proxy group type is `Smart`.

## Configuration Priority

```text
Rule-level override
  > Smart proxy group configuration
  > Global configuration
  > Default sticky behavior
```

When fields are absent, follow the next available higher level.

## Rule-Level Override

Rules may add parameters after the proxy target:

```yaml
rules:
  - DOMAIN-SUFFIX,api.example.com,SmartProxy,smart-distribution=weighted-random,smart-candidate-count=3
  - DOMAIN-SUFFIX,login.example.com,SmartProxy,smart-distribution=sticky
```

Supported parameters:

```text
smart-distribution=sticky
smart-distribution=weighted-random
smart-distribution=weighted-round-robin
smart-candidate-count=<integer 1-10>
```

Only apply these controls for rules whose target is a Smart proxy group.

The current `/rules` response does not need to change for basic compatibility. Rule parameters can be edited through the existing raw/configuration editor.

If the upstream UI implements structured rule metadata later, it may add:

```json
{
  "smartDistribution": "weighted-random",
  "smartCandidateCount": 3
}
```

These fields should remain optional.

## `/configs` Compatibility

`GET /configs` response includes:

```json
{
  "smart-distribution": "sticky",
  "smart-candidate-count": 3
}
```

UI fallback:

```typescript
const distribution = config["smart-distribution"] ?? "sticky"
const candidateCount = config["smart-candidate-count"] ?? 3
```

`PATCH /configs` accepts the same Smart global fields:

```json
{
  "smart-distribution": "weighted-random",
  "smart-candidate-count": 3
}
```

PATCH validation uses the same strict semantics as configuration parsing:
`smart-candidate-count` must be an integer in `1`–`10` and
`smart-distribution` must be one of the supported modes. Invalid values return
`400 Bad Request` without modifying the configuration. Omitted fields keep
their current values.

The updated global defaults apply to Smart groups created by subsequent
configuration reloads when the configuration file omits the global Smart
fields. Explicit Smart fields in the configuration file take precedence on
reload, and already running Smart groups keep their validated values until the
configuration is reloaded.

## Existing Proxy Update Interface

The existing fixed-node interface remains unchanged:

```text
PUT /proxies/{name}
```

```json
{
  "name": "node-a"
}
```

Do not send `distribution` or `candidateCount` in this request.

Existing fixed-node behavior must remain independent from Smart distribution mode.

## `/connections` Compatibility

Connection metadata includes optional fields:

```json
{
  "smartDistribution": "weighted-random",
  "smartCandidateCount": 3
}
```

These fields are available on:

- REST connection snapshots;
- WebSocket connection snapshots.

UI fallback:

```typescript
if (connection.smartDistribution) {
  // Display the effective rule-level distribution override.
}

if (connection.smartCandidateCount) {
  // Display the effective candidate count override.
}
```

Existing connection APIs remain unchanged:

- `GET /connections`
- `DELETE /connections/{id}`
- `DELETE /connections/smart/{id}`

The WebSocket endpoint `GET /connections` accepts an optional `interval` query
parameter in milliseconds (default `1000`). Values that are non-positive,
non-numeric or overflow the timer range return `400 Bad Request` instead of
causing a panic. Non-WebSocket requests ignore the parameter.

## Required UI Screens

### Global Settings

Add:

- Distribution mode dropdown.
- Candidate count input.

Display:

- `sticky` as the default.
- `weighted-random` as an opt-in mode.
- `weighted-round-robin` as an opt-in mode.

### Smart Proxy Group Editor

Show controls only for `type: smart`:

- Distribution mode.
- Candidate count.
- An option such as "Follow global setting".

Suggested saved values:

```yaml
distribution: weighted-random
candidate-count: 3
```

If inheritance is used, omit both fields from the proxy group configuration.

### Rule Editor

Optionally add controls for rules targeting a Smart proxy group:

- Distribution mode.
- Candidate count.
- Enable/disable each override.

Do not display these controls for:

- `DIRECT`
- `REJECT`
- Select, url-test, fallback, or load-balance groups
- Any non-Smart proxy group

### Smart Group Details

Show:

- Effective distribution mode.
- Effective candidate count.
- Candidate nodes selected by existing Smart filtering.
- Whether the value comes from:
  - rule;
  - proxy group;
  - global configuration;
  - default.

### Connection Details

Optionally show:

- `smartDistribution`
- `smartCandidateCount`

Missing fields should not produce UI errors or extra sections.

## Minimal Integration

The minimum UI integration is:

1. Read optional `distribution` and `candidateCount` fields for Smart proxy groups.
2. Add Smart proxy group distribution controls.
3. Read optional `smart-distribution` and `smart-candidate-count` from `/configs`.
4. Use `sticky` and `3` as UI fallbacks.
5. Leave existing fixed-node, `/rules`, and `/connections` operations unchanged.

No migration or UI data rewrite is required for existing configurations.

