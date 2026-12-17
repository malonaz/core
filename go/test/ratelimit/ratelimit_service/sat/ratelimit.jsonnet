// The limits the sat holds the mock service's callers to (go/ratelimit).
local mock(method) = '/malonaz.test.mock.v1.MockService/' + method;

{
  rules: [
    { id: 'by-address', methods: [mock('Echo')], key_cel: 'client.ip_address', limits: [{ permits: 3, period: '3s', persistent: true }, { permits: 4, period: '3600s', persistent: true }] },
    { id: 'by-principal', methods: [mock('Echo')], key_cel: 'principal.subject', limits: [{ permits: 2, period: '3600s', persistent: true }] },
    { id: 'by-message', methods: [mock('Echo')], key_cel: 'request.message', limits: [{ permits: 2, period: '3600s', persistent: true }] },
    // Would refuse a message's second call: it refuses none.
    { id: 'trial', methods: [mock('Echo')], key_cel: 'request.message', limits: [{ permits: 1, period: '3600s', persistent: true }], dry_run: true },
    { id: 'streams', methods: [mock('EchoStream')], key_cel: 'client.ip_address', limits: [{ permits: 1, period: '3600s', persistent: true }] },
  ],
}
