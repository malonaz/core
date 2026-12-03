// Who may call the sat's servers (go/authentication/v2).
local acquirePermits = '/malonaz.ratelimit.ratelimit_service.v1.RateLimitService/AcquirePermits';

{
  service_accounts: [
    // The services themselves: what onyx hands to their Start.
    { id: 'rate-limit-service' },
    // The limited server carries its callers' sessions to the rate limit service.
    { id: 'mock-service', grants: [{ role: 'carrier', scope: '*' }] },
    // The tests calling the rate limit service themselves, and two API clients of the mock service.
    { id: 'sat', grants: [{ role: 'limiter', scope: '*' }] },
    { id: 'alice' },
    { id: 'bob' },
  ],
  roles: [
    { id: 'public', rules: [{ methods: ['/malonaz.test.mock.v1.MockService/*'] }] },
    { id: 'limiter', rules: [{ methods: [acquirePermits] }] },
    { id: 'carrier', rules: [{ methods: [acquirePermits], condition_cel: 'caller.subject != "" && principal.subject != caller.subject' }] },
  ],
  public_roles: ['public'],
}
